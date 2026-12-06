package ru.redmopag.requests;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.redmopag.requests.dto.ApiError;
import ru.redmopag.requests.dto.AvailabilityResponse;
import ru.redmopag.requests.dto.ErrorCode;
import ru.redmopag.requests.dto.RequestOrder;
import ru.redmopag.requests.dto.UnknownReason;
import ru.redmopag.requests.store.RequestStore;
import ru.redmopag.requests.warehouse.WarehouseCallException;
import ru.redmopag.requests.warehouse.WarehouseClient;
import ru.redmopag.requests.warehouse.WarehouseResult;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.regex.Pattern;

/**
 * Сервис заявок. Две операции:
 *  - GET /v1/parts/{sku}/availability?quantity=N - проверка наличия, синхронный вызов склада
 *    через конвейер защиты (см. WarehouseClient);
 *  - GET /v1/requests/{number} - просмотр заявки из памяти, склада не касается и доступен всегда.
 *
 * Сервер работает на виртуальных потоках: ожидающие склад проверки не занимают пул потоков,
 * поэтому просмотр остаётся быстрым, пока другие пользователи ждут склад.
 */
public class RequestService {

    private static final Logger log = LoggerFactory.getLogger("Сервис заявок");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern SKU = Pattern.compile("[A-Za-z0-9._-]+");
    private static final String PARTS_PREFIX = "/v1/parts/";
    private static final String AVAILABILITY_SUFFIX = "/availability";
    private static final String REQUESTS_PREFIX = "/v1/requests/";

    private final Settings settings = new Settings();
    private final RequestStore store = new RequestStore();
    private final WarehouseClient warehouse = new WarehouseClient(settings);

    public static void main(String[] args) throws IOException {
        new RequestService().start();
    }

    private void start() throws IOException {
        String clientSummary = settings.summary(); // до start(): сбой здесь не оставит полуживой сервер
        HttpServer server = HttpServer.create(new InetSocketAddress(settings.port), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", this::route);
        server.start();
        log.info("Сервис заявок готов на порту {}: проверка GET /v1/parts/{{sku}}/availability?quantity=N, "
                + "просмотр GET /v1/requests/{{номер}}", settings.port);
        log.info("Клиент склада: {}", clientSummary);
    }

    private void route(HttpExchange exchange) {
        try (exchange) {
            dispatch(exchange);
        } catch (Exception e) {
            log.error("Необработанный сбой на {}: {}", exchange.getRequestURI().getPath(), e.toString());
        }
    }

    private void dispatch(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        if (path.equals("/health/ready")) {
            // readiness не зависит от склада: сервис остаётся готовым, пока работает просмотр
            respondJson(exchange, 200, Map.of("ready", true, "warehouseCircuit", warehouse.circuitState()));
        } else if (path.equals("/health/live")) {
            respondJson(exchange, 200, Map.of("live", true));
        } else if (path.startsWith(PARTS_PREFIX) && path.endsWith(AVAILABILITY_SUFFIX)) {
            handleAvailability(exchange, skuOf(path));
        } else if (path.startsWith(REQUESTS_PREFIX) && path.length() > REQUESTS_PREFIX.length()) {
            handleView(exchange, path.substring(REQUESTS_PREFIX.length()));
        } else {
            respondJson(exchange, 404, new ApiError(ErrorCode.NOT_FOUND, null, null));
        }
    }

    private void handleAvailability(HttpExchange exchange, String sku) throws IOException {
        if (!exchange.getRequestMethod().equals("GET")) {
            respondJson(exchange, 405, new ApiError(ErrorCode.METHOD_NOT_ALLOWED, null, null));
            return;
        }
        if (!SKU.matcher(sku).matches()) {
            respondJson(exchange, 400, new ApiError(ErrorCode.INVALID_SKU, sku, null));
            return;
        }
        int quantity;
        try {
            quantity = quantityOf(exchange);
        } catch (IllegalArgumentException e) {
            // некорректный запрос отсекаем до похода на склад
            respondJson(exchange, 400, new ApiError(ErrorCode.INVALID_QUANTITY, null, null));
            log.info("Проверка {}: отклонено 400 ({})", sku, e.getMessage());
            return;
        }
        checkAvailability(exchange, sku, quantity);
    }

    private void checkAvailability(HttpExchange exchange, String sku, int quantity) throws IOException {
        long start = System.nanoTime();
        try {
            WarehouseResult result = warehouse.check(sku, quantity);
            switch (result) {
                case WarehouseResult.Available a -> {
                    respondJson(exchange, 200, AvailabilityResponse.known(sku, quantity, a.available()));
                    log.info("Проверка {} x{}: {} за {} мс", sku, quantity,
                            a.available() ? "достаточно" : "не хватает", elapsedMs(start));
                }
                case WarehouseResult.UnknownSku u -> {
                    respondJson(exchange, 404, new ApiError(ErrorCode.UNKNOWN_SKU, sku, null));
                    log.info("Проверка {} x{}: артикул неизвестен за {} мс", sku, quantity, elapsedMs(start));
                }
            }
        } catch (RequestNotPermitted e) {
            // Rate Limiting на входе: шторм проверок не доходит ни до переборки, ни до склада
            exchange.getResponseHeaders().set("Retry-After", "1");
            respondJson(exchange, 429, new ApiError(ErrorCode.RATE_LIMITED, sku, null));
            log.warn("Проверка {} x{} отклонена лимитером ({} разрешений/с)",
                    sku, quantity, settings.rateLimitPerSec);
        } catch (CallNotPermittedException e) {
            respondJson(exchange, 503, AvailabilityResponse.unknown(sku, quantity, UnknownReason.CIRCUIT_OPEN,
                    "выключатель разомкнут: склад считается недоступным, вызов не выполнялся"));
            log.warn("Проверка {} x{}: цепь разомкнута, мгновенный отказ", sku, quantity);
        } catch (BulkheadFullException e) {
            respondJson(exchange, 503, AvailabilityResponse.unknown(sku, quantity, UnknownReason.BULKHEAD_FULL,
                    "все %d слотов склада заняты (ожидание %d мс исчерпано)"
                            .formatted(settings.bulkheadSlots, settings.bulkheadWaitMs)));
            log.warn("Проверка {} x{}: переборка склада заполнена", sku, quantity);
        } catch (WarehouseCallException e) {
            respondJson(exchange, 503, AvailabilityResponse.unknown(sku, quantity, e.reason(), e.getMessage()));
            log.warn("Проверка {} x{}: наличие неизвестно ({}) за {} мс: {}",
                    sku, quantity, e.reason(), elapsedMs(start), e.getMessage());
        }
    }

    /** Просмотр заявки: локальное чтение из памяти - ни склада, ни переборки, ни выключателя. */
    private void handleView(HttpExchange exchange, String number) throws IOException {
        long start = System.nanoTime();
        RequestOrder order = store.find(number);
        if (order == null) {
            respondJson(exchange, 404, new ApiError(ErrorCode.REQUEST_NOT_FOUND, null, number));
        } else {
            respondJson(exchange, 200, order);
        }
        log.info("Просмотр заявки {}: {} за {} мс", number,
                order == null ? "не найдена" : "отдана", elapsedMs(start));
    }

    private static String skuOf(String path) {
        return path.substring(PARTS_PREFIX.length(), path.length() - AVAILABILITY_SUFFIX.length());
    }

    private static int quantityOf(HttpExchange exchange) {
        String query = exchange.getRequestURI().getRawQuery();
        if (query != null) {
            for (String pair : query.split("&")) {
                String[] kv = pair.split("=", 2);
                if (kv.length == 2 && kv[0].equals("quantity")) {
                    return parseQuantity(kv[1]);
                }
            }
        }
        throw new IllegalArgumentException("параметр quantity обязателен");
    }

    private static int parseQuantity(String raw) {
        int quantity;
        try {
            quantity = Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("quantity не число: " + raw);
        }
        if (quantity < 1) {
            throw new IllegalArgumentException("quantity должен быть >= 1");
        }
        return quantity;
    }

    private static void respondJson(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] bytes = JSON.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}

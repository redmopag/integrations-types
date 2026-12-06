package ru.redmopag.requests.stub;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Имитатор внешнего склада: контракт warehouse.openapi.json + управляемые сбои.
 *
 *   ok    - отвечает сразу (задержка 50-150 мс);
 *   slow  - держит каждое соединение 10 с - ответ опаздывает;
 *   down  - отвечает 503 «временно недоступен»;
 *   flaky - через раз отвечает 503 - видно работу повторов клиента.
 *
 * Режим переключается без перезапуска: curl -X POST 'localhost:8081/control?mode=slow'
 */
public class WarehouseStub {

    private static final Logger log = LoggerFactory.getLogger("Склад (имитатор)");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> MODES = Set.of("ok", "slow", "down", "flaky");
    private static final long SLOW_DELAY_MS = 10_000;

    /** Свободные остатки; прочие артикулы - 404 «неизвестный артикул». */
    private static final Map<String, Integer> STOCK = Map.of("P-42", 5, "P-17", 2);

    private final AtomicReference<String> mode =
            new AtomicReference<>(System.getenv().getOrDefault("WAREHOUSE_MODE", "ok"));

    public static void main(String[] args) throws IOException {
        new WarehouseStub().start();
    }

    private void start() throws IOException {
        int port = Integer.parseInt(System.getenv().getOrDefault("PORT", "8081"));
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", this::route);
        server.start();
        log.info("Имитатор склада готов на порту {} (режим {}): GET /v1/parts/{{sku}}/availability?quantity=N, "
                + "остатки {}", port, mode.get(), STOCK);
        log.info("Переключение режима: curl -X POST 'localhost:{}/control?mode=ok|slow|down|flaky'", port);
    }

    private void route(HttpExchange exchange) {
        try (exchange) {
            String path = exchange.getRequestURI().getPath();
            if (path.equals("/control")) {
                control(exchange);
            } else if (path.startsWith("/v1/parts/") && path.endsWith("/availability")) {
                availability(exchange, path.substring("/v1/parts/".length(),
                        path.length() - "/availability".length()));
            } else {
                respondJson(exchange, 404, Map.of("error", "NOT_FOUND"));
            }
        } catch (Exception e) {
            log.error("Необработанный сбой на {}: {}", exchange.getRequestURI().getPath(), e.toString());
        }
    }

    private void control(HttpExchange exchange) throws IOException, InterruptedException {
        if (exchange.getRequestMethod().equals("POST")) {
            String newMode = queryParam(exchange.getRequestURI().getRawQuery(), "mode");
            if (newMode == null || !MODES.contains(newMode)) {
                respondJson(exchange, 400, Map.of("error", "UNKNOWN_MODE", "modes", List.copyOf(MODES)));
                return;
            }
            String old = mode.getAndSet(newMode);
            log.warn("Режим имитатора: {} -> {}", old, newMode);
        }
        respondJson(exchange, 200, Map.of("mode", mode.get()));
    }

    private void availability(HttpExchange exchange, String sku) throws IOException, InterruptedException {
        long start = System.nanoTime();
        int quantity = parseQuantity(exchange);
        if (quantity < 1) {
            respondJson(exchange, 400, Map.of("error", "INVALID_QUANTITY"));
            return;
        }
        Integer stock = STOCK.get(sku);
        if (stock == null) {
            respondJson(exchange, 404, Map.of("error", "UNKNOWN_SKU", "sku", sku));
            log.info("GET {} x{} -> 404 за {} мс (артикул неизвестен)",
                    sku, quantity, elapsedMs(start));
            return;
        }
        switch (mode.get()) {
            case "slow" -> Thread.sleep(SLOW_DELAY_MS);
            case "ok" -> Thread.sleep(ThreadLocalRandom.current().nextLong(50, 150));
            case "flaky" -> {
                if (ThreadLocalRandom.current().nextBoolean()) {
                    respondJson(exchange, 503, Map.of("error", "SERVICE_UNAVAILABLE"));
                    log.info("GET {} x{} -> 503 за {} мс (режим flaky)", sku, quantity, elapsedMs(start));
                    return;
                }
            }
            case "down" -> {
                respondJson(exchange, 503, Map.of("error", "SERVICE_UNAVAILABLE"));
                log.info("GET {} x{} -> 503 за {} мс (режим down)", sku, quantity, elapsedMs(start));
                return;
            }
            default -> { }
        }
        respondJson(exchange, 200, Map.of("sku", sku, "quantity", quantity, "available", stock >= quantity));
        log.info("GET {} x{} -> available={} за {} мс", sku, quantity, stock >= quantity, elapsedMs(start));
    }

    private static int parseQuantity(HttpExchange exchange) {
        String raw = queryParam(exchange.getRequestURI().getRawQuery(), "quantity");
        try {
            return raw == null ? -1 : Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private static String queryParam(String query, String name) {
        if (query == null) {
            return null;
        }
        for (String pair : query.split("&")) {
            String[] kv = pair.split("=", 2);
            if (kv.length == 2 && kv[0].equals(name)) {
                return kv[1];
            }
        }
        return null;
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

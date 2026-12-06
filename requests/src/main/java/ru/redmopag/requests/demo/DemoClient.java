package ru.redmopag.requests.demo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Демо-клиент: раз в несколько секунд запускает пачку параллельных проверок наличия и тут же,
 * не дожидаясь их ответов, открывает заявку диспетчером.
 * Пока проверки ждут медленный склад, просмотр заявки отвечает за единицы миллисекунд.
 */
public class DemoClient {

    private static final Logger log = LoggerFactory.getLogger("Демо-клиент");

    private record Check(String sku, int quantity) {
    }

    // 404 намеренно не входит - успех 404-ответа прерывал бы серию неудач выключателя
    private static final List<Check> CHECKS = List.of(
            new Check("P-42", 3),
            new Check("P-42", 2),
            new Check("P-17", 1),
            new Check("P-17", 3),
            new Check("P-42", 10));

    private final String baseUrl = System.getenv().getOrDefault("REQUESTS_URL", "http://localhost:8080");
    private final int concurrency = intEnv("CHECK_CONCURRENCY", CHECKS.size());
    private final long intervalMs = longEnv("INTERVAL_MS", 5_000);
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2))
            .build();

    public static void main(String[] args) throws Exception {
        new DemoClient().run();
    }

    private void run() throws Exception {
        log.info("Демо-клиент готов: каждые {} с - {} параллельных проверок + просмотр заявки 427 ({})",
                intervalMs / 1000, concurrency, baseUrl);
        while (true) {
            cycle();
            Thread.sleep(intervalMs);
        }
    }

    private void cycle() throws Exception {
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<String>> futures = CHECKS.stream()
                    .limit(concurrency)
                    .map(check -> pool.submit(() -> runCheck(check)))
                    .toList();
            // просмотр запускаем до join: пока проверки висят на складе, диспетчер не должен ждать
            long start = System.nanoTime();
            String view = call("GET /v1/requests/427", "/v1/requests/427");
            log.info("Диспетчер: GET /v1/requests/427 -> {} за {} мс (пока другие ждут склад)",
                    view, (System.nanoTime() - start) / 1_000_000);
            for (Future<String> future : futures) {
                future.get();
            }
        }
    }

    private String runCheck(Check check) {
        long start = System.nanoTime();
        String path = "/v1/parts/%s/availability?quantity=%d".formatted(check.sku(), check.quantity());
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                    .timeout(Duration.ofSeconds(30)) // щедрый таймаут демо-клиента: смотрим, как долго отвечает сам сервис
                    .GET()
                    .build();
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            log.info("Пользователь: GET {} -> {} {} за {} мс", path, response.statusCode(),
                    response.body(), (System.nanoTime() - start) / 1_000_000);
            return response.statusCode() + " " + response.body();
        } catch (IOException | InterruptedException e) {
            log.warn("Пользователь: GET {} не дошёл до ответа за {} мс: {}",
                    path, (System.nanoTime() - start) / 1_000_000, e);
            return "нет ответа: " + e;
        }
    }

    private String call(String name, String path) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                    .timeout(Duration.ofSeconds(30))
                    .GET()
                    .build();
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            return "%d %s".formatted(response.statusCode(), response.body());
        } catch (IOException | InterruptedException e) {
            return "сервис заявок недоступен: " + e;
        }
    }

    private static int intEnv(String name, int fallback) {
        return Integer.parseInt(System.getenv().getOrDefault(name, String.valueOf(fallback)));
    }

    private static long longEnv(String name, long fallback) {
        return Long.parseLong(System.getenv().getOrDefault(name, String.valueOf(fallback)));
    }
}

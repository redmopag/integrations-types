package ru.redmopag.requests;

import java.util.Map;

public final class Settings {

    public final String warehouseBaseUrl;
    public final int port;
    public final int connectTimeoutMs;
    public final int requestTimeoutMs;
    public final int retryAttempts;
    public final long retryBackoffMs;
    public final int breakerFailures;
    public final int breakerOpenMs;
    public final int bulkheadSlots;
    public final int bulkheadWaitMs;
    public final int rateLimitPerSec;

    public Settings() {
        Map<String, String> env = System.getenv();
        warehouseBaseUrl = env.getOrDefault("WAREHOUSE_BASE_URL", "http://localhost:8081");
        port = intEnv(env, "PORT", 8080);
        connectTimeoutMs = intEnv(env, "WAREHOUSE_CONNECT_TIMEOUT_MS", 1000);
        requestTimeoutMs = intEnv(env, "WAREHOUSE_REQUEST_TIMEOUT_MS", 2000);
        retryAttempts = intEnv(env, "WAREHOUSE_RETRY_ATTEMPTS", 2);
        retryBackoffMs = intEnv(env, "WAREHOUSE_RETRY_BACKOFF_MS", 300);
        breakerFailures = intEnv(env, "WAREHOUSE_BREAKER_FAILURES", 5);
        breakerOpenMs = intEnv(env, "WAREHOUSE_BREAKER_OPEN_MS", 30_000);
        bulkheadSlots = intEnv(env, "WAREHOUSE_BULKHEAD", 10);
        bulkheadWaitMs = intEnv(env, "WAREHOUSE_BULKHEAD_WAIT_MS", 1000);
        rateLimitPerSec = intEnv(env, "CHECK_RATE_LIMIT_PER_SEC", 10);
    }

    public String summary() {
        // скобки обязательны: без них .formatted() применился бы только ко второму литералу
        return ("склад=%s, connect=%d мс, request=%d мс, попыток=%d (пауза %d мс), "
                + "выключатель=%d неудач/%d мс, переборка=%d слотов (ожидание %d мс), лимит=%d/с")
                .formatted(warehouseBaseUrl, connectTimeoutMs, requestTimeoutMs, retryAttempts,
                        retryBackoffMs, breakerFailures, breakerOpenMs, bulkheadSlots,
                        bulkheadWaitMs, rateLimitPerSec);
    }

    private static int intEnv(Map<String, String> env, String name, int fallback) {
        return Integer.parseInt(env.getOrDefault(name, String.valueOf(fallback)));
    }

    private static long longEnv(Map<String, String> env, String name, long fallback) {
        return Long.parseLong(env.getOrDefault(name, String.valueOf(fallback)));
    }
}

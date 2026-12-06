package ru.redmopag.requests.warehouse;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.core.IntervalFunction;
import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.redmopag.requests.Settings;
import ru.redmopag.requests.dto.UnknownReason;
import ru.redmopag.requests.dto.WarehouseAvailability;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.function.Supplier;

/**
 * Клиент внешнего склада с конвейером защиты (Resilience4j), наружу - внутрь:
 * RateLimiter -> CircuitBreaker -> Bulkhead -> Retry -> HTTP-вызов с таймаутом
 */
public class WarehouseClient {

    private static final Logger log = LoggerFactory.getLogger("Склад-клиент");
    private static final ObjectMapper JSON = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private final Settings settings;
    private final HttpClient http;
    private final RateLimiter rateLimiter;
    private final CircuitBreaker breaker;
    private final Bulkhead bulkhead;
    private final Retry retry;

    public WarehouseClient(Settings settings) {
        this.settings = settings;
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(settings.connectTimeoutMs))
                .build();
        this.rateLimiter = buildRateLimiter(settings);
        this.breaker = buildBreaker(settings);
        this.bulkhead = buildBulkhead(settings);
        this.retry = buildRetry(settings);
        breaker.getEventPublisher().onStateTransition(event ->
                log.warn("Выключатель склада: {} -> {}",
                        event.getStateTransition().getFromState(), event.getStateTransition().getToState()));
    }

    public WarehouseResult check(String sku, int quantity) {
        Supplier<WarehouseResult> pipeline = RateLimiter.decorateSupplier(rateLimiter,
                CircuitBreaker.decorateSupplier(breaker,
                        Bulkhead.decorateSupplier(bulkhead,
                                Retry.decorateSupplier(retry, () -> callOnce(sku, quantity)))));
        return pipeline.get();
    }

    public String circuitState() {
        return breaker.getState().name();
    }

    /** Одна HTTP-попытка; таймаут задаёт сам HttpClient, отдельного таймера нет. */
    private WarehouseResult callOnce(String sku, int quantity) {
        HttpRequest request = HttpRequest.newBuilder(URI.create("%s/v1/parts/%s/availability?quantity=%d"
                        .formatted(settings.warehouseBaseUrl, sku, quantity)))
                .timeout(Duration.ofMillis(settings.requestTimeoutMs))
                .GET()
                .build();
        HttpResponse<String> response;
        try {
            response = http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (HttpTimeoutException e) {
            throw new WarehouseCallException(UnknownReason.TIMEOUT,
                    "истёк таймаут %d мс".formatted(settings.requestTimeoutMs));
        } catch (IOException e) {
            throw new WarehouseCallException(UnknownReason.UNAVAILABLE,
                    "склад недоступен: %s".formatted(e.getMessage()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new WarehouseCallException(UnknownReason.UNAVAILABLE, "вызов прерван");
        }
        return switch (response.statusCode()) {
            case 200 -> parse200(response.body());
            case 404 -> new WarehouseResult.UnknownSku();
            // 400 от склада при валидном с нашей стороны запросе - нарушение контракта, повтор бессмыслен
            case 400 -> throw new WarehouseCallException(UnknownReason.BAD_REQUEST,
                    "склад вернул 400: %s".formatted(response.body()));
            default -> throw new WarehouseCallException(UnknownReason.UNAVAILABLE,
                    "склад вернул %d".formatted(response.statusCode()));
        };
    }

    private WarehouseResult parse200(String body) {
        try {
            return new WarehouseResult.Available(JSON.readValue(body, WarehouseAvailability.class).available());
        } catch (IOException e) {
            throw new WarehouseCallException(UnknownReason.BAD_REQUEST,
                    "нечитаемое тело ответа: %s".formatted(body));
        }
    }

    private static RateLimiter buildRateLimiter(Settings s) {
        RateLimiterConfig config = RateLimiterConfig.custom()
                .limitForPeriod(s.rateLimitPerSec)
                .limitRefreshPeriod(Duration.ofSeconds(1))
                .timeoutDuration(Duration.ZERO) // без ожидания разрешения: сразу отказ
                .build();
        return RateLimiter.of("check", config);
    }

    private static CircuitBreaker buildBreaker(Settings s) {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(s.breakerFailures) // окно = порогу: размыкание после неудач подряд
                .minimumNumberOfCalls(s.breakerFailures)
                .failureRateThreshold(100f)
                .waitDurationInOpenState(Duration.ofMillis(s.breakerOpenMs))
                .permittedNumberOfCallsInHalfOpenState(1)
                // переполненная переборка говорит о нашем трафике, а не о здоровье склада - не считаем
                .ignoreExceptions(BulkheadFullException.class)
                .build();
        return CircuitBreaker.of("warehouse", config);
    }

    private static Bulkhead buildBulkhead(Settings s) {
        BulkheadConfig config = BulkheadConfig.custom()
                .maxConcurrentCalls(s.bulkheadSlots)
                .maxWaitDuration(Duration.ofMillis(s.bulkheadWaitMs))
                .build();
        return Bulkhead.of("warehouse", config);
    }

    private static Retry buildRetry(Settings s) {
        RetryConfig config = RetryConfig.custom()
                .maxAttempts(s.retryAttempts)
                .intervalFunction(IntervalFunction.ofExponentialRandomBackoff(s.retryBackoffMs, 2.0, 0.5))
                .retryOnException(e -> e instanceof WarehouseCallException w && w.reason().isRetryable())
                .build();
        return Retry.of("warehouse", config);
    }
}

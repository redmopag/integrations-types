package ru.redmopag.overhaul;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Delivery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.redmopag.overhaul.config.Messages;
import ru.redmopag.overhaul.config.Rabbit;
import ru.redmopag.overhaul.config.Topology;
import ru.redmopag.overhaul.dto.Estimate;
import ru.redmopag.overhaul.dto.EstimateItem;
import ru.redmopag.overhaul.dto.RepairRequest;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class Initiator {

    private static final Logger log = LoggerFactory.getLogger("Инициатор");
    private static final ObjectMapper JSON = new ObjectMapper();

    private static final List<String> WELLS = List.of("W-101", "W-102", "W-203", "W-305"); // заглушка скважин
    private static final List<String> WORK_TYPES = List.of("drilling", "electrical", "logistics");
    private static final long REQUEST_INTERVAL_MS = 10_000L;
    private static final long ESTIMATE_TIMEOUT_MS = 90_000L;

    private final Map<String, Long> pending = new ConcurrentHashMap<>(); // requestId -> время отправки

    public static void main(String[] args) throws Exception {
        new Initiator().run();
    }

    private void run() throws Exception {
        try (
                Connection connection = Rabbit.connect("initiator");
                Channel channel = connection.createChannel();
                ScheduledExecutorService watchdog = Executors.newSingleThreadScheduledExecutor()) {

            channel.queueDeclare(Topology.REQUESTS, true, false, false, null);
            channel.queueDeclare(Topology.ESTIMATES, true, false, false, null);
            channel.basicQos(1);
            channel.basicConsume(Topology.ESTIMATES, false,
                    (tag, delivery) -> onEstimate(channel, delivery), tag -> { });

            watchdog.scheduleAtFixedRate(this::checkPending, 15, 15, TimeUnit.SECONDS);

            log.info("Инициатор готов: составная заявка каждые 10 с");
            publishRequests(channel);
        }
    }

    private void publishRequests(Channel channel) throws Exception { // бесконечная отправка заявок
        while (true) {
            RepairRequest request = nextRequest();
            channel.basicPublish("", Topology.REQUESTS,
                    Messages.persistentJson(request.requestId(), request.requestId()),
                    JSON.writeValueAsBytes(request));
            pending.put(request.requestId(), System.currentTimeMillis());
            log.info("Отправлена заявка {} на капремонт {}: виды работ {}",
                    request.requestId(), request.well(), request.works());
            Thread.sleep(REQUEST_INTERVAL_MS);
        }
    }

    private RepairRequest nextRequest() {
        List<String> works = new ArrayList<>(WORK_TYPES);
        Collections.shuffle(works);
        works = works.subList(0, ThreadLocalRandom.current().nextInt(1, works.size() + 1));
        return new RepairRequest(UUID.randomUUID().toString(), WELLS.get(ThreadLocalRandom.current().nextInt(WELLS.size())),
                List.copyOf(works));
    }

    private void onEstimate(Channel channel, Delivery delivery) throws IOException {
        String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
        try {
            Estimate estimate = JSON.readValue(body, Estimate.class);
            logEstimate(estimate);
            pending.remove(estimate.requestId());
            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
        } catch (JsonProcessingException e) {
            log.error("Смета отклонена как нечитаемая ({}): {}", e.getMessage(), body);
            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
        }
    }

    private void logEstimate(Estimate estimate) {
        if (estimate.complete()) {
            log.info("Заявка {}: получена смета - итого {} $, {} дн. ({})", estimate.requestId(),
                    fmt(estimate.totalCostUsd()), estimate.totalDays(), formatItems(estimate));
        } else {
            log.warn("Заявка {}: получена ЧАСТИЧНАЯ смета - итого {} $, {} дн. (без расчёта: {})",
                    estimate.requestId(), fmt(estimate.totalCostUsd()), estimate.totalDays(), missing(estimate));
        }
    }

    /**
     * Для проверки крайнего случая, когда все исполнители промолчали: тогда агрегатор группу вообще
     * не создаёт и тоже молчит; без этого предупреждения заявка исчезала бы
     * из логов незаметно.
     */
    private void checkPending() {
        long now = System.currentTimeMillis();
        pending.entrySet().removeIf(entry -> {
            boolean expired = now - entry.getValue() > ESTIMATE_TIMEOUT_MS;
            if (expired) {
                log.warn("Смета по заявке {} не получена за {} с", entry.getKey(), ESTIMATE_TIMEOUT_MS / 1000);
            }
            return expired;
        });
    }

    private static String formatItems(Estimate estimate) {
        return estimate.items().stream()
                .map(item -> item.received()
                        ? item.workType() + " " + fmt(item.costUsd()) + " $ / " + item.days() + " дн."
                        : item.workType() + " - нет расчёта")
                .collect(Collectors.joining(", "));
    }

    private static List<String> missing(Estimate estimate) {
        return estimate.items().stream()
                .filter(item -> !item.received())
                .map(EstimateItem::workType)
                .toList();
    }

    private static String fmt(double value) {
        return String.format("%.2f", value);
    }
}

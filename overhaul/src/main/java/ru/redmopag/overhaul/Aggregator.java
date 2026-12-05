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
import ru.redmopag.overhaul.dto.WorkQuote;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class Aggregator {

    private static final Logger log = LoggerFactory.getLogger("Агрегатор");
    private static final ObjectMapper JSON = new ObjectMapper();

    private static final long TOMBSTONE_MS = 120_000L; // закрытые заявки помним два тайм-аута
    private static final long SWEEP_INTERVAL_MS = 5_000L;

    private final Channel consumer;
    private final Channel sweeper;
    private final Map<String, RequestGroup> groups = new ConcurrentHashMap<>();
    private final Map<String, Long> closedUntil = new ConcurrentHashMap<>(); // requestId -> время, до которого заявка закрыта
    private final Queue<Long> ackLater = new ConcurrentLinkedQueue<>();     // теги групп, закрытых фоном

    Aggregator(Connection connection) throws IOException {
        this.consumer = connection.createChannel();
        this.sweeper = connection.createChannel();
    }

    public static void main(String[] args) throws Exception {
        try (Connection connection = Rabbit.connect("aggregator");
             ScheduledExecutorService service = Executors.newSingleThreadScheduledExecutor()) {
            new Aggregator(connection).run(service);
        }
    }

    private void run(ScheduledExecutorService service) throws Exception {
        consumer.queueDeclare(Topology.REPLIES, true, false, false, null);
        consumer.queueDeclare(Topology.ESTIMATES, true, false, false, null);
        // расчёты подтверждаются только при закрытии группы, поэтому prefetch > 1:
        // единица заблокировала бы доставку второго расчёта той же группы
        consumer.basicQos(100);
        consumer.basicConsume(Topology.REPLIES, false, (tag, delivery) -> onQuote(delivery), tag -> { });

        service.scheduleAtFixedRate(this::sweep, SWEEP_INTERVAL_MS, SWEEP_INTERVAL_MS, TimeUnit.MILLISECONDS);

        log.info("Агрегатор готов: собирает расчёты из {}", Topology.REPLIES);
        Thread.currentThread().join(); // рабочий цикл живёт в потоке потребителя
    }

    private void onQuote(Delivery delivery) throws IOException {
        ackPending();
        String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
        long tag = delivery.getEnvelope().getDeliveryTag();
        try {
            WorkQuote quote = JSON.readValue(body, WorkQuote.class);
            if (isClosed(quote.requestId())) {
                // дубль или опоздавший расчёт - иначе он создал бы фантомную группу
                log.info("Расчёт «{}» по закрытой заявке {} игнорируется", quote.workType(), quote.requestId());
                consumer.basicAck(tag, false);
                return;
            }
            collect(quote, tag);
        } catch (JsonProcessingException e) {
            log.error("Расчёт отклонён как нечитаемый ({}): {}", e.getMessage(), body);
            consumer.basicAck(tag, false);
        }
    }

    private void collect(WorkQuote quote, long tag) throws IOException {
        RequestGroup group = groups.computeIfAbsent(quote.requestId(), id -> new RequestGroup(quote));
        if (!group.add(quote, tag)) {
            return; // комплект не собран - расчёт оставляем неподтверждённым: при падении группа пересоберётся
        }
        if (!groups.remove(quote.requestId(), group)) {
            return; // группу только что закрыл тайм-аут - смета уже опубликована
        }
        publish(group, consumer);
        closedUntil.put(quote.requestId(), System.currentTimeMillis() + TOMBSTONE_MS);
        for (long deliveryTag : group.tags()) {
            consumer.basicAck(deliveryTag, false);
        }
    }

    // закрывает группы с истёкшим дедлайном частичной сметой
    private void sweep() {
        try {
            long now = System.currentTimeMillis();
            for (RequestGroup group : groups.values()) {
                if (group.expired(now) && groups.remove(group.requestId(), group)) {
                    publish(group, sweeper);
                    closedUntil.put(group.requestId(), now + TOMBSTONE_MS);
                    ackLater.addAll(group.tags());
                }
            }
            closedUntil.entrySet().removeIf(entry -> entry.getValue() < now);
        } catch (Exception e) {
            log.error("Сбой фоновой проверки групп", e);
        }
    }

    private void publish(RequestGroup group, Channel channel) throws IOException {
        Estimate estimate = group.toEstimate();
        channel.basicPublish("", Topology.ESTIMATES,
                Messages.persistentJson(estimate.requestId(), estimate.requestId()),
                JSON.writeValueAsBytes(estimate));
        if (estimate.complete()) {
            log.info("Заявка {}: все расчёты собраны, смета отправлена инициатору", estimate.requestId());
        } else {
            log.warn("Заявка {}: тайм-аут, отправлена частичная смета без {}", estimate.requestId(), missing(estimate));
        }
    }

    // теги фоново закрытых групп подтверждаются здесь, а не из фонового потока:
    // канал потребителя из чужого потока не трогаем; до подтверждения брокер держит их unacked
    private void ackPending() throws IOException {
        for (Long tag; (tag = ackLater.poll()) != null; ) {
            consumer.basicAck(tag, false);
        }
    }

    private boolean isClosed(String requestId) {
        return System.currentTimeMillis() < closedUntil.getOrDefault(requestId, 0L);
    }

    private static List<String> missing(Estimate estimate) {
        return estimate.items().stream()
                .filter(item -> !item.received())
                .map(EstimateItem::workType)
                .toList();
    }
}

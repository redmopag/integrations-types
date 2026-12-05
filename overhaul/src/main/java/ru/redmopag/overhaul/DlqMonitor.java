package ru.redmopag.overhaul;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Delivery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.redmopag.overhaul.config.Rabbit;
import ru.redmopag.overhaul.config.Topology;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

public class DlqMonitor {

    private static final String X_DEATH_HEADER = "x-death";

    public static void main(String[] args) throws Exception {
        List<String> workTypes = List.of(System.getenv()
                .getOrDefault("WORK_TYPES", "drilling,electrical,logistics").split(","));
        Logger log = LoggerFactory.getLogger("DLQ-монитор");

        try (Connection connection = Rabbit.connect("dlq-monitor");
             Channel channel = connection.createChannel()) {

            channel.exchangeDeclare(Topology.DLX, "direct", true);
            for (String workType : workTypes) {
                channel.queueDeclare(Topology.dlq(workType), true, false, false, null);
                channel.queueBind(Topology.dlq(workType), Topology.DLX, workType);
                channel.basicConsume(Topology.dlq(workType), false,
                        (tag, delivery) -> report(channel, delivery, log), tag -> { });
            }

            log.info("Мониторит DLQ видов работ: {}", workTypes);
            Thread.currentThread().join(); // рабочий цикл живёт в потоке потребителя
        }
    }

    private static void report(Channel channel, Delivery delivery, Logger log) throws IOException {
        String workType = delivery.getEnvelope().getRoutingKey();
        String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
        log.warn("[{}] позиция из очереди {}, причина: {}, сообщение: {}",
                workType, fromQueue(delivery), reason(delivery), body);
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
    }

    // x-death добавляет брокер: expired - истёк TTL, rejected - отклонил исполнитель
    private static String fromQueue(Delivery delivery) {
        Map<?, ?> death = firstDeath(delivery);
        return death == null ? "?" : String.valueOf(death.get("queue"));
    }

    private static String reason(Delivery delivery) {
        Map<?, ?> death = firstDeath(delivery);
        return death == null ? "?" : String.valueOf(death.get("reason"));
    }

    private static Map<?, ?> firstDeath(Delivery delivery) {
        if (delivery.getProperties().getHeaders() == null) {
            return null;
        }
        Object death = delivery.getProperties().getHeaders().get(X_DEATH_HEADER);
        return death instanceof List<?> deaths && !deaths.isEmpty() && deaths.getFirst() instanceof Map<?, ?> first
                ? first
                : null;
    }
}

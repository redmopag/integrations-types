package ru.redmopag.trading;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Delivery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.redmopag.trading.config.Rabbit;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

public class DlqMonitor {

    private static final String DLX = "oil.price.dlx";
    private static final String X_DEATH_HEADER = "x-death";

    public static void main(String[] args) throws Exception {
        List<String> departments = List.of(System.getenv()
                .getOrDefault("DEPARTMENTS", "accounting,oil_depot,analytics").split(","));
        Logger log = LoggerFactory.getLogger("DLQ-монитор");

        try (Connection connection = Rabbit.connect("dlq-monitor");
             Channel channel = connection.createChannel()) {

            channel.exchangeDeclare(DLX, "direct", true);
            for (String dept : departments) {
                String dlq = "oil.price.dlq." + dept;
                channel.queueDeclare(dlq, true, false, false, null);
                channel.queueBind(dlq, DLX, dept);
                channel.basicConsume(dlq, false, (tag, delivery) -> report(channel, delivery, log), tag -> { });
            }

            log.info("Мониторит DLQ отделов: {}", departments);
            Thread.currentThread().join();
        }
    }

    private static void report(Channel channel, Delivery delivery, Logger log) throws IOException {
        String dept = delivery.getEnvelope().getRoutingKey();
        String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
        String fromQueue = "?";
        String reason = "?";

        Object death = delivery.getProperties().getHeaders() == null
                ? null
                : delivery.getProperties().getHeaders().get(X_DEATH_HEADER);
        if (death instanceof List<?> deaths && !deaths.isEmpty()
                && deaths.get(0) instanceof Map<?, ?> first) {
            fromQueue = String.valueOf(first.get("queue"));
            reason = String.valueOf(first.get("reason"));
        }

        log.warn("[{}] из очереди {}, причина: {}, сообщение: {}", dept, fromQueue, reason, body);
        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
    }
}

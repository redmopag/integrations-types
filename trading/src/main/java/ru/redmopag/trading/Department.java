package ru.redmopag.trading;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Delivery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.redmopag.trading.config.Rabbit;
import ru.redmopag.trading.dto.PriceUpdate;
import ru.redmopag.trading.processor.PriceProcessor;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

public class Department {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String EXCHANGE = "oil.price";
    private static final String DLX = "oil.price.dlx";

    private static final String QUEUE_PREFIX = "oil.price.";
    private static final String DLQ_PREFIX = "oil.price.dlq.";

    private final String dept;
    private final double failRate;
    private final String queue;
    private final String dlq;
    private final PriceProcessor processor;
    private final Logger log;

    public Department(String dept, double failRate, PriceProcessor processor) {
        this.dept = dept;
        this.failRate = failRate;
        this.queue = QUEUE_PREFIX + dept;
        this.dlq = DLQ_PREFIX + dept;
        this.processor = processor;
        this.log = LoggerFactory.getLogger(dept);
    }

    public static void main(String[] args) throws Exception {
        String dept = System.getenv().getOrDefault("DEPARTMENT", "accounting");
        double failRate = Double.parseDouble(System.getenv().getOrDefault("FAIL_RATE", "0.2"));
        new Department(dept, failRate, PriceProcessor.forDept(dept)).run();
    }

    private void run() throws Exception {
        try (Connection connection = Rabbit.connect(dept);
             Channel channel = connection.createChannel()) {

            declareTopology(channel);
            channel.basicConsume(queue, false, (tag, delivery) -> handle(channel, delivery), tag -> { });
            log.info("Подписан на {} через очередь {}, DLQ: {}", EXCHANGE, queue, dlq);

            Thread.currentThread().join();
        }
    }

    private void declareTopology(Channel channel) throws IOException {
        channel.exchangeDeclare(DLX, "direct", true);
        channel.queueDeclare(dlq, true, false, false, null);
        channel.queueBind(dlq, DLX, dept);

        Map<String, Object> queueArgs = Map.of(
                "x-dead-letter-exchange", DLX,       // «мёртвые» сообщения уезжают в DLX
                "x-dead-letter-routing-key", dept,   // ...и попадают в DLQ именно этого отдела
                "x-message-ttl", 60_000L);           // цена старше минуты неактуальна -> в DLQ
        channel.exchangeDeclare(EXCHANGE, "fanout", true);
        channel.queueDeclare(queue, true, false, false, queueArgs);
        channel.queueBind(queue, EXCHANGE, "");
        channel.basicQos(1);
    }

    private void handle(Channel channel, Delivery delivery) throws IOException {
        String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
        try {
            PriceUpdate update = JSON.readValue(body, PriceUpdate.class);
            if (update.priceUsd() <= 0) {
                throw new IllegalArgumentException("некорректная цена: " + update.priceUsd());
            }
            if (ThreadLocalRandom.current().nextDouble() < failRate) {
                // имитация сбоя обработки: у каждого отдела свой независимый «кубик»
                throw new IllegalStateException("сбой обработки в отделе");
            }

            processor.onPrice(update.priceUsd());
            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
        } catch (Exception e) {
            log.error("Сообщение {} отклонено ({}), уходит в {}", body, e.getMessage(), dlq);
            // requeue = false: не возвращать в очередь, а отправить в DLX -> DLQ отдела
            channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, false);
        }
    }
}

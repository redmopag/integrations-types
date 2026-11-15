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
import ru.redmopag.overhaul.dto.WorkItem;
import ru.redmopag.overhaul.dto.WorkQuote;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

public class Executor {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final long POSITION_TTL_MS = 30_000L;

    private final String workType;
    private final Tariff tariff;
    private final double failRate;
    private final Logger log;

    public Executor(String workType, double failRate) {
        this.workType = workType;
        this.tariff = Tariff.forWorkType(workType);
        this.failRate = failRate;
        this.log = LoggerFactory.getLogger(workType);
    }

    public static void main(String[] args) throws Exception {
        String workType = System.getenv().getOrDefault("WORK_TYPE", "drilling");
        double failRate = Double.parseDouble(System.getenv().getOrDefault("FAIL_RATE", "0"));
        new Executor(workType, failRate).run();
    }

    private void run() throws Exception {
        try (Connection connection = Rabbit.connect(workType);
             Channel channel = connection.createChannel()) {

            declareTopology(channel);
            // prefetch = 1: пока позиция не подтверждена, брокер не присылает следующую;
            channel.basicQos(1);
            channel.basicConsume(Topology.workQueue(workType), false,
                    (tag, delivery) -> handle(channel, delivery), tag -> { });
            log.info("Исполнитель «{}» готов, слушает {}", workType, Topology.workQueue(workType));

            Thread.currentThread().join(); // рабочий цикл живёт в потоке потребителя
        }
    }

    private void declareTopology(Channel channel) throws IOException {
        declareDeadLetter(channel);
        channel.exchangeDeclare(Topology.WORK_EXCHANGE, "direct", true);
        channel.queueDeclare(Topology.workQueue(workType), true, false, false, Map.of(
                "x-message-ttl", POSITION_TTL_MS,
                "x-dead-letter-exchange", Topology.DLX,
                "x-dead-letter-routing-key", workType));
        channel.queueBind(Topology.workQueue(workType), Topology.WORK_EXCHANGE, workType);
        // очередь ответов обязана существовать до публикации - иначе расчёт потеряется молча
        channel.queueDeclare(Topology.REPLIES, true, false, false, null);
    }

    private void declareDeadLetter(Channel channel) throws IOException {
        channel.exchangeDeclare(Topology.DLX, "direct", true);
        channel.queueDeclare(Topology.dlq(workType), true, false, false, null);
        channel.queueBind(Topology.dlq(workType), Topology.DLX, workType);
    }

    private void handle(Channel channel, Delivery delivery) throws IOException {
        String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
        long tag = delivery.getEnvelope().getDeliveryTag();
        try {
            WorkQuote quote = calculate(JSON.readValue(body, WorkItem.class));
            // сначала публикуем расчёт, потом подтверждаем позицию: сбой между ними
            // даст дубль расчёта - агрегатор его отфильтрует
            channel.basicPublish("", replyTo(delivery),
                    Messages.persistentJson(quote.requestId(), quote.requestId() + ":" + quote.sequenceNumber()),
                    JSON.writeValueAsBytes(quote));
            channel.basicAck(tag, false);
            log.info("Заявка {}: расчёт «{}» - {} $, {} дн.",
                    quote.requestId(), workType, fmt(quote.costUsd()), quote.days());
        } catch (JsonProcessingException | IllegalStateException e) {
            log.error("Позиция отклонена ({}), уходит в {}: {}", e.getMessage(), Topology.dlq(workType), body);
            channel.basicNack(tag, false, false);
        }
    }

    private WorkQuote calculate(WorkItem item) throws IOException {
        try {
            Thread.sleep(ThreadLocalRandom.current().nextLong(2000, 5000));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("расчёт прерван", e);
        }
        if (ThreadLocalRandom.current().nextDouble() < failRate) {
            throw new IllegalStateException("сбой обработки"); // имитация сбоя
        }
        return new WorkQuote(item.requestId(), item.well(), item.workType(), item.works(),
                item.sequenceNumber(), item.sequenceSize(), tariff.randomCost(), tariff.randomDays());
    }

    private static String replyTo(Delivery delivery) {
        String replyTo = delivery.getProperties().getReplyTo();
        return replyTo == null || replyTo.isBlank() ? Topology.REPLIES : replyTo;
    }

    private static String fmt(double value) {
        return String.format("%.2f", value);
    }
}

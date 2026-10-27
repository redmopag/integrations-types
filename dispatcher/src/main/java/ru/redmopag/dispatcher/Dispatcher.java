package ru.redmopag.dispatcher;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.redmopag.dispatcher.config.Rabbit;
import ru.redmopag.dispatcher.dto.RepairRequest;

import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

public class Dispatcher {

    private static final Logger log = LoggerFactory.getLogger("Диспетчер");
    private static final ObjectMapper JSON = new ObjectMapper();

    private static final String QUEUE = "well.repair.requests";
    private static final String APPLICATION_JSON = "application/json";
    private static final List<String> WELLS = List.of("W-101", "W-102", "W-203", "W-305");
    private static final List<String> TYPES = List.of("ремонт", "обслуживание");

    public static void main(String[] args) throws Exception {
        try (Connection connection = Rabbit.connect("dispatcher");
             Channel channel = connection.createChannel()) {

            channel.queueDeclare(QUEUE, true, false, false, null);
            log.info("Диспетчерская готова, очередь {}", QUEUE);

            publishRequests(channel);
        }
    }

    private static void publishRequests(Channel channel) throws Exception {
        long id = 0;
        while (true) {
            RepairRequest request = new RepairRequest(id, random(WELLS), random(TYPES));
            String body = JSON.writeValueAsString(request);
            channel.basicPublish("", QUEUE, persistent(id), body.getBytes(StandardCharsets.UTF_8));
            log.info("Отправлена заявка {}", body);

            id++;
            Thread.sleep(5000);
        }
    }

    private static AMQP.BasicProperties persistent(long id) {
        return new AMQP.BasicProperties.Builder()
                .deliveryMode(2) // persistent: заявка переживает рестарт брокера (Guaranteed Delivery)
                .contentType(APPLICATION_JSON)
                .messageId(String.valueOf(id))
                .timestamp(new Date())
                .build();
    }

    private static String random(List<String> values) {
        return values.get(ThreadLocalRandom.current().nextInt(values.size()));
    }
}

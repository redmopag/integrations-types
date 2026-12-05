package ru.redmopag.dispatcher;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Delivery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.redmopag.dispatcher.config.Rabbit;
import ru.redmopag.dispatcher.dto.RepairRequest;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ThreadLocalRandom;

public class Brigade {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String QUEUE = "well.repair.requests";

    public static void main(String[] args) throws Exception {
        String name = System.getenv().getOrDefault("BRIGADE_NAME", "Бригада");
        Logger log = LoggerFactory.getLogger(name);

        try (Connection connection = Rabbit.connect(name);
             Channel channel = connection.createChannel()) {

            channel.queueDeclare(QUEUE, true, false, false, null);
            // prefetch = 1: пока заявка не подтверждена, брокер не присылает следующую,
            // поэтому заявки распределяются по свободным бригадам, а не копятся у одной
            channel.basicQos(1);

            channel.basicConsume(QUEUE, false, (tag, delivery) -> handle(channel, delivery, log), tag -> { });
            log.info("{} готова, слушает очередь {}", name, QUEUE);

            Thread.currentThread().join(); // рабочий цикл живёт в потоке потребителя
        }
    }

    private static void handle(Channel channel, Delivery delivery, Logger log) throws IOException {
        String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
        try {
            RepairRequest request = JSON.readValue(body, RepairRequest.class);
            log.info("Выехала на скважину {} (заявка {}, тип: {})", request.well(), request.id(), request.type());

            Thread.sleep(ThreadLocalRandom.current().nextLong(3000, 6000)); // работа на скважине

            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
            log.info("Заявка {} выполнена", request.id());
        } catch (Exception e) {
            // нечитаемую заявку нельзя ни выполнить, ни вернуть в работу - фиксируем и пропускаем,
            // иначе она зависнет в очереди и заблокирует поток заявок
            log.error("Заявка отклонена как нечитаемая ({}): {}", e.getMessage(), body);
            channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
        }
    }
}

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
import ru.redmopag.overhaul.dto.RepairRequest;
import ru.redmopag.overhaul.dto.WorkItem;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class Gateway {

    private static final Logger log = LoggerFactory.getLogger("Шлюз");
    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        try (Connection connection = Rabbit.connect("gateway");
             Channel channel = connection.createChannel()) {

            channel.queueDeclare(Topology.REQUESTS, true, false, false, null);
            channel.exchangeDeclare(Topology.WORK_EXCHANGE, "direct", true);
            channel.basicQos(1);

            channel.basicConsume(Topology.REQUESTS, false, (tag, delivery) -> handle(channel, delivery), tag -> { });
            log.info("Шлюз готов: заявки из {}, позиции в exchange {}", Topology.REQUESTS, Topology.WORK_EXCHANGE);

            Thread.currentThread().join(); // рабочий цикл живёт в потоке потребителя
        }
    }

    private static void handle(Channel channel, Delivery delivery) throws IOException {
        String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
        long tag = delivery.getEnvelope().getDeliveryTag();
        try {
            RepairRequest request = JSON.readValue(body, RepairRequest.class);
            publishWorkItems(channel, request);
            // подтверждаем заявку только после публикации всех позиций: при сбое она вернётся
            // в очередь, а дубли позиций отфильтрует агрегатор
            channel.basicAck(tag, false);
        } catch (JsonProcessingException e) {
            // нечитаемую заявку нельзя ни разобрать, ни вернуть отправителю - пропускаем
            log.error("Заявка отклонена как нечитаемая ({}): {}", e.getMessage(), body);
            channel.basicAck(tag, false);
        } catch (IOException e) {
            log.error("Не удалось разослать позиции заявки, возврат в очередь: {}", body);
            channel.basicNack(tag, false, true);
        }
    }

    private static void publishWorkItems(Channel channel, RepairRequest request) throws IOException {
        for (WorkItem item : split(request)) {
            channel.basicPublish(Topology.WORK_EXCHANGE, item.workType(),
                    Messages.persistentJson(item.requestId(),
                            item.requestId() + ":" + item.sequenceNumber(), Topology.REPLIES),
                    JSON.writeValueAsBytes(item));
            log.info("Заявка {}: позиция {}/{} «{}» отправлена исполнителю",
                    request.requestId(), item.sequenceNumber(), item.sequenceSize(), item.workType());
        }
    }

    private static List<WorkItem> split(RepairRequest request) {
        List<WorkItem> items = new ArrayList<>();
        for (int i = 0; i < request.works().size(); i++) {
            items.add(new WorkItem(request.requestId(), request.well(),
                    request.works().get(i), request.works(), i + 1, request.works().size()));
        }
        return items;
    }
}

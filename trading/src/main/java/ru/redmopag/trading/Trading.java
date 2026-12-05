package ru.redmopag.trading;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.redmopag.trading.config.Rabbit;
import ru.redmopag.trading.dto.PriceUpdate;

import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.concurrent.ThreadLocalRandom;

public class Trading {

    private static final Logger log = LoggerFactory.getLogger("Трейдинг");
    private static final ObjectMapper JSON = new ObjectMapper();

    private static final String EXCHANGE = "oil.price";
    private static final String APPLICATION_JSON = "application/json";

    public static void main(String[] args) throws Exception {
        try (Connection connection = Rabbit.connect("trading");
             Channel channel = connection.createChannel()) {

            // fanout: копия сообщения уходит в каждую привязанную очередь, routing_key игнорируется
            channel.exchangeDeclare(EXCHANGE, "fanout", true);
            log.info("Трейдинг готов, публикует цены в exchange {}", EXCHANGE);

            publishPrices(channel);
        }
    }

    private static void publishPrices(Channel channel) throws Exception {
        double price = 80.0;
        long id = 0;
        while (true) {
            id++;
            price = Math.round((price + ThreadLocalRandom.current().nextDouble(-2, 2)) * 100) / 100.0;

            PriceUpdate update = new PriceUpdate(id, "Brent", price);
            String body = JSON.writeValueAsString(update);
            channel.basicPublish(EXCHANGE, "", persistent(id), body.getBytes(StandardCharsets.UTF_8));
            log.info("Опубликована цена {}", body);

            Thread.sleep(5000);
        }
    }

    private static AMQP.BasicProperties persistent(long id) {
        return new AMQP.BasicProperties.Builder()
                .deliveryMode(2) // persistent: копия цены переживает рестарт брокера
                .contentType(APPLICATION_JSON)
                .messageId(String.valueOf(id))
                .timestamp(new Date())
                .build();
    }
}

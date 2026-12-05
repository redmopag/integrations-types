package ru.redmopag.overhaul.config;

import com.rabbitmq.client.AMQP;

import java.util.Date;

// единый источник политики сообщения: всё, что уходит в брокера, обязано быть
// persistent-JSON - рассинхрон копий этой настройки тихо бы ломал Guaranteed Delivery
public final class Messages {

    private Messages() {
    }

    public static AMQP.BasicProperties persistentJson(String correlationId, String messageId) {
        return persistentJson(correlationId, messageId, null);
    }

    public static AMQP.BasicProperties persistentJson(String correlationId, String messageId, String replyTo) {
        return new AMQP.BasicProperties.Builder()
                .deliveryMode(2)
                .contentType("application/json")
                .correlationId(correlationId)
                .messageId(messageId)
                .replyTo(replyTo)
                .timestamp(new Date())
                .build();
    }
}

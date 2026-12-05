package ru.redmopag.dispatcher.config;

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import java.io.IOException;
import java.util.concurrent.TimeoutException;

public final class Rabbit {

    private Rabbit() {
    }

    public static Connection connect(String name) throws IOException, TimeoutException {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(System.getenv().getOrDefault("RABBIT_HOST", "localhost"));
        factory.setAutomaticRecoveryEnabled(true); // переподключение при рестарте брокера
        return factory.newConnection(name);
    }
}

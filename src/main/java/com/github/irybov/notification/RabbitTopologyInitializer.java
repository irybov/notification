package com.github.irybov.notification;

import java.io.IOException;
import java.util.Map;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;

import io.micronaut.rabbitmq.connect.ChannelInitializer;
import jakarta.inject.Singleton;

@Singleton
public class RabbitTopologyInitializer extends ChannelInitializer {

    static final String EXCHANGE = "bankdemo";
//    static final String QUEUE = "bankdemo.notifications";
    static final String QUEUE = "bankdemo.notifications.micronaut";
    static final String ROUTING_KEY = "KEY";
    static final String DLQ_EXCHANGE = "DLX";
//    static final String DLQ_QUEUE = "bankdemo.notifications.dlq";
    static final String DLQ_QUEUE = "bankdemo.notifications.micronaut.dlq";

    @Override
    public void initialize(Channel channel, String name) throws IOException {
    	
        channel.exchangeDeclare(DLQ_EXCHANGE, BuiltinExchangeType.DIRECT, true);
        channel.queueDeclare(DLQ_QUEUE, true, false, false, null);
        channel.queueBind(DLQ_QUEUE, DLQ_EXCHANGE, QUEUE);

        channel.exchangeDeclare(EXCHANGE, BuiltinExchangeType.TOPIC, true);
        channel.queueDeclare(QUEUE, true, false, false, Map.of(
                "x-dead-letter-exchange", DLQ_EXCHANGE,
                "x-dead-letter-routing-key", QUEUE
        ));
        channel.queueBind(QUEUE, EXCHANGE, ROUTING_KEY);
    }
}

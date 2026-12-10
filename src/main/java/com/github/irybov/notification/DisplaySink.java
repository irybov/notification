package com.github.irybov.notification;

import java.io.IOException;
import java.util.Map;

import io.micronaut.context.BeanProvider;
import io.micronaut.core.type.Argument;
import io.micronaut.json.JsonMapper;
import io.micronaut.rabbitmq.annotation.Queue;
import io.micronaut.rabbitmq.annotation.RabbitListener;

@RabbitListener
public class DisplaySink {

    private static final Argument<Map<Integer, Double>> MAP_TYPE =
            Argument.mapOf(Integer.class, Double.class);

    private final BeanProvider<DisplayClient> displayClient;
    private final JsonMapper jsonMapper;

    public DisplaySink(BeanProvider<DisplayClient> displayClient, JsonMapper jsonMapper) {
        this.displayClient = displayClient;
        this.jsonMapper = jsonMapper;
    }

    @InterceptSink
    @Queue(value = RabbitTopologyInitializer.QUEUE, reQueue = false)
    public void receive(String data) throws IOException {
    	
        if (data == null || data.isBlank()) {
            throw new IllegalArgumentException("Incoming message is empty");
        }

        Map<Integer, Double> validatedMap = jsonMapper.readValue(data, MAP_TYPE);

        if (validatedMap == null || validatedMap.isEmpty()) {
            throw new IllegalArgumentException("Payload map cannot be null or empty");
        }

        for (Map.Entry<Integer, Double> entry : validatedMap.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                throw new IllegalArgumentException("Invalid map entry: " + entry);
            }
        }
        displayClient.get().send(validatedMap);
    }
}

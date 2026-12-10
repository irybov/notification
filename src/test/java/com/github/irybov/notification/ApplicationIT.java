package com.github.irybov.notification;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import com.sun.net.httpserver.HttpServer;
import io.micronaut.context.ApplicationContext;
import io.micronaut.json.JsonMapper;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import io.micronaut.test.support.TestPropertyProvider;
import jakarta.inject.Inject;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

@MicronautTest
@TestInstance(Lifecycle.PER_CLASS)
class ApplicationIT implements TestPropertyProvider {

    static final RabbitMQContainer rabbitmq =new RabbitMQContainer(DockerImageName.parse("rabbitmq:4.3.6-alpine"));

    private static final String EXCHANGE = RabbitTopologyInitializer.EXCHANGE;
    private static final String DLQ = RabbitTopologyInitializer.DLQ_QUEUE;
    private static final String KEY = RabbitTopologyInitializer.ROUTING_KEY;

    @Inject
    ApplicationContext context;
    @Inject
    ConnectionFactory connectionFactory;
    @Inject
    JsonMapper mapper;
    @Inject
    MyInterceptor interceptor;

    private HttpServer mockHttpServer;
    private final List<String> receivedBodies = new CopyOnWriteArrayList<>();
    private final AtomicBoolean failRequests = new AtomicBoolean(false);

    private Connection connection;
    private Channel channel;
    private Map<Integer, Double> data;
    private String json;

    @Override
    public Map<String, String> getProperties() {
        if (!rabbitmq.isRunning()) rabbitmq.start();
        return Map.of(
                "external.service.url", "http://localhost:4567/javalin",
                "rabbitmq.host", rabbitmq.getHost(),
                "rabbitmq.port", String.valueOf(rabbitmq.getAmqpPort()),
                "rabbitmq.username", rabbitmq.getAdminUsername(),
                "rabbitmq.password", rabbitmq.getAdminPassword()
        );
    }

    @BeforeAll
    void prepare() throws Exception {
        mockHttpServer = HttpServer.create(new InetSocketAddress("localhost", 4567), 0);
        mockHttpServer.createContext("/javalin/display", exchange -> {
            assertThat(exchange.getRequestMethod()).isEqualTo("POST");
            assertThat(exchange.getRequestHeaders().getFirst("Content-Type")).contains("application/json");

            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            receivedBodies.add(body);

            int status = failRequests.get() ? 500 : 204;
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        mockHttpServer.start();

        connection = connectionFactory.newConnection();

        data = new LinkedHashMap<>(2);
        data.put(1, -3.00);
        data.put(2, 44.00);
        json = mapper.writeValueAsString(data);
    }

    @BeforeEach
    void resetState() throws IOException {
        receivedBodies.clear();
        failRequests.set(false);
        interceptor.getAtomicReference().set(null);
        channel = connection.createChannel();
        channel.queuePurge(DLQ);
    }

    @Test
    void context_loading() {
        assertThat(context).isNotNull();
        assertThat(rabbitmq.isRunning()).isTrue();
        assertThat(context.getBean(DisplaySink.class)).isNotNull();
        assertThat(context.getBean(DisplayClient.class)).isNotNull();
        assertThat(context.getBean(MyInterceptor.class)).isNotNull();
    }

    @Test
    void message_consuming() throws Exception {
        channel.basicPublish(EXCHANGE, KEY, null, json.getBytes(StandardCharsets.UTF_8));

        AtomicReference<String> atomicMessage = interceptor.getAtomicReference();
        Awaitility.await().untilAsserted(() -> {
            assertThat(atomicMessage.get()).isEqualTo(json);
            assertThat(receivedBodies).hasSize(1);
            assertThat(mapper.readValue(receivedBodies.getFirst(), Map.class))
                    .isEqualTo(Map.of("1", -3.00, "2", 44.00));
        });

        assertThat(channel.basicGet(DLQ, true)).isNull();
    }

    @Test
    void external_failure() throws Exception {
        failRequests.set(true);

        channel.basicPublish(EXCHANGE, KEY, null, json.getBytes(StandardCharsets.UTF_8));

        AtomicReference<GetResponse> atomicMessage = new AtomicReference<>();
        Awaitility.await().untilAsserted(() -> {
            GetResponse message = channel.basicGet(DLQ, true);
            assertThat(message).isNotNull();
            atomicMessage.set(message);
        });

        GetResponse received = atomicMessage.get();
        assertThat(received.getProps().getHeaders().get("x-death")).isNotNull();
        assertThat(received.getBody()).isEqualTo(json.getBytes(StandardCharsets.UTF_8));
        assertThat(receivedBodies).hasSize(1);
    }

    @Test
    void dead_letters_queue() throws Exception {
        String[] payload = new String[5];
        payload[0] = "null";
        payload[1] = " ";
        payload[2] = "{}";
        payload[3] = "XYZ";
        data.clear();
        data.put(1, -3.00);
        data.put(2, null);
        payload[4] = mapper.writeValueAsString(data);

        for (String corrupted : payload) {
            channel.basicPublish(EXCHANGE, KEY, null, corrupted.getBytes(StandardCharsets.UTF_8));

            AtomicReference<GetResponse> atomicMessage = new AtomicReference<>();
            Awaitility.await().untilAsserted(() -> {
                GetResponse message = channel.basicGet(DLQ, true);
                assertThat(message).isNotNull();
                atomicMessage.set(message);
            });

            GetResponse received = atomicMessage.get();
            assertThat(received.getProps().getHeaders().get("x-death")).isNotNull();
            assertThat(received.getBody()).isEqualTo(corrupted.getBytes(StandardCharsets.UTF_8));
        }
    }
    
    @AfterEach
    void closeChannel() throws Exception {
        if (channel != null && channel.isOpen()) {
            channel.close();
        }
    }

    @AfterAll
    void clear() throws Exception {
        if (mockHttpServer != null) {
            mockHttpServer.stop(0);
        }
        if (channel != null && channel.isOpen()) {
            channel.close();
        }
        if (connection != null && connection.isOpen()) {
            connection.close();
        }
    }
}

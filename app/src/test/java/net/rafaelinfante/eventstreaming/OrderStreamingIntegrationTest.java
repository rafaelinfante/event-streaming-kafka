package net.rafaelinfante.eventstreaming;

import net.rafaelinfante.eventstreaming.order.OrderCommandService;
import net.rafaelinfante.eventstreaming.order.OrderSnapshot;
import net.rafaelinfante.eventstreaming.order.domain.OrderLineItem;
import net.rafaelinfante.eventstreaming.overview.LiveCounters;
import net.rafaelinfante.eventstreaming.readmodel.OrderQueryService;
import net.rafaelinfante.eventstreaming.streams.StreamsQueryService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Testcontainers
class OrderStreamingIntegrationTest {

    private static final Network NETWORK = Network.newNetwork();

    @Container
    static final ConfluentKafkaContainer KAFKA =
            new ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.9.8"))
                    .withListener("kafka:19092")
                    .withNetwork(NETWORK)
                    .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                    .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                    .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1");

    @Container
    static final GenericContainer<?> SCHEMA_REGISTRY =
            new GenericContainer<>(DockerImageName.parse("confluentinc/cp-schema-registry:7.9.8"))
                    .withNetwork(NETWORK)
                    .dependsOn(KAFKA)
                    .withExposedPorts(8081)
                    .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                    .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
                    .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
                    .withEnv("SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR", "1")
                    .waitingFor(Wait.forHttp("/subjects").forStatusCode(200));

    @Container
    static final MySQLContainer<?> MYSQL =
            new MySQLContainer<>(DockerImageName.parse("mysql:8.4"))
                    .withDatabaseName("orders");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.properties.schema.registry.url", OrderStreamingIntegrationTest::schemaRegistryUrl);
        registry.add("spring.kafka.streams.properties.schema.registry.url", OrderStreamingIntegrationTest::schemaRegistryUrl);
        // Isolate Streams state and id per run so a stale store never leaks across runs.
        registry.add("spring.kafka.streams.application-id", () -> "it-" + UUID.randomUUID());
        registry.add("spring.datasource.url", MYSQL::getJdbcUrl);
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
    }

    private static String schemaRegistryUrl() {
        return "http://" + SCHEMA_REGISTRY.getHost() + ":" + SCHEMA_REGISTRY.getMappedPort(8081);
    }

    @Autowired
    OrderCommandService commands;
    @Autowired
    OrderQueryService queries;
    @Autowired
    StreamsQueryService streamsQueries;
    @Autowired
    LiveCounters counters;

    @Test
    void a_placed_order_flows_to_both_read_models_and_reserves_stock() {
        OrderSnapshot placed = commands.place("cust-integration",
                List.of(new OrderLineItem("SKU-2002", 2, 11900)));
        String orderId = placed.orderId();

        await().atMost(Duration.ofSeconds(40)).ignoreExceptions().untilAsserted(() ->
                assertThat(queries.get(orderId).status()).isEqualTo("PLACED"));

        commands.pay(orderId);

        await().atMost(Duration.ofSeconds(40)).ignoreExceptions().untilAsserted(() ->
                assertThat(queries.get(orderId).status()).isEqualTo("PAID"));

        await().atMost(Duration.ofSeconds(40)).ignoreExceptions().untilAsserted(() ->
                assertThat(streamsQueries.orderSummary(orderId)).hasValueSatisfying(summary ->
                        assertThat(summary.status()).isEqualTo("PAID")));

        await().atMost(Duration.ofSeconds(40)).untilAsserted(() ->
                assertThat(counters.reserved()).isGreaterThanOrEqualTo(1));
    }

    @Test
    void an_unknown_product_order_is_dead_lettered() {
        commands.place("cust-poison", List.of(new OrderLineItem("SKU-9999", 1, 9900)));

        await().atMost(Duration.ofSeconds(40)).untilAsserted(() ->
                assertThat(counters.deadLettered()).isGreaterThanOrEqualTo(1));
    }
}

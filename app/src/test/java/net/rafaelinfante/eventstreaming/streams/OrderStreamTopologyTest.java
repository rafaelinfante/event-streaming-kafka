package net.rafaelinfante.eventstreaming.streams;

import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import net.rafaelinfante.eventstreaming.avro.OrderEvent;
import net.rafaelinfante.eventstreaming.avro.Product;
import net.rafaelinfante.eventstreaming.config.Topics;
import net.rafaelinfante.eventstreaming.order.OrderEventAvroMapper;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent.OrderPaid;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent.OrderPlaced;
import net.rafaelinfante.eventstreaming.order.domain.OrderLineItem;
import net.rafaelinfante.eventstreaming.streams.model.OrderSummary;
import net.rafaelinfante.eventstreaming.streams.model.ProductSales;
import net.rafaelinfante.eventstreaming.streams.model.RevenueBucket;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class OrderStreamTopologyTest {

    private static final String SCOPE = "topology-test";
    private static final String SCHEMA_REGISTRY_URL = "mock://" + SCOPE;
    private static final Instant T0 = Instant.parse("2026-06-27T10:00:00Z");

    private final OrderEventAvroMapper mapper = new OrderEventAvroMapper();

    private TopologyTestDriver driver;
    private TestInputTopic<String, OrderEvent> orderEvents;
    private TestInputTopic<String, Product> products;

    @BeforeEach
    void setUp() {
        OrderStreamTopology topology = new OrderStreamTopology(SCHEMA_REGISTRY_URL);
        StreamsBuilder builder = new StreamsBuilder();
        topology.buildTopology(builder);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "topology-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        driver = new TopologyTestDriver(builder.build(), props);

        orderEvents = driver.createInputTopic(Topics.ORDER_EVENTS,
                new StringSerializer(), this.<OrderEvent>avroSerde().serializer());
        products = driver.createInputTopic(Topics.PRODUCTS,
                new StringSerializer(), this.<Product>avroSerde().serializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
        MockSchemaRegistry.dropScope(SCOPE);
    }

    @Test
    void order_summary_store_folds_the_lifecycle() {
        String orderId = "order-1";
        place(orderId, "SKU-2002", 2, 11900);
        pay(orderId, 23800);

        KeyValueStore<String, OrderSummary> store = driver.getKeyValueStore(StoreNames.ORDER_SUMMARY);
        OrderSummary summary = store.get(orderId);

        assertThat(summary.status()).isEqualTo("PAID");
        assertThat(summary.itemCount()).isEqualTo(2);
        assertThat(summary.totalMinor()).isEqualTo(23800);
    }

    @Test
    void product_sales_store_enriches_through_the_catalog_join() {
        products.pipeInput("SKU-2002", product("SKU-2002", "Mechanical Keyboard", "Electronics", 11900));

        place("order-1", "SKU-2002", 2, 11900);
        place("order-2", "SKU-2002", 3, 11900);

        KeyValueStore<String, ProductSales> store = driver.getKeyValueStore(StoreNames.PRODUCT_SALES);
        ProductSales sales = store.get("SKU-2002");

        assertThat(sales.name()).isEqualTo("Mechanical Keyboard");
        assertThat(sales.category()).isEqualTo("Electronics");
        assertThat(sales.unitsSold()).isEqualTo(5);
        assertThat(sales.revenueMinor()).isEqualTo(5 * 11900L);
    }

    @Test
    void revenue_window_accumulates_placed_orders() {
        place("order-1", "SKU-2002", 2, 11900);
        place("order-2", "SKU-2002", 1, 11900);

        WindowStore<String, RevenueBucket> store = driver.getWindowStore(StoreNames.REVENUE_WINDOW);
        RevenueBucket bucket = null;
        try (KeyValueIterator<Windowed<String>, RevenueBucket> it = store.all()) {
            while (it.hasNext()) {
                bucket = it.next().value;
            }
        }

        assertThat(bucket).isNotNull();
        assertThat(bucket.orderCount()).isEqualTo(2);
        assertThat(bucket.revenueMinor()).isEqualTo(3 * 11900L);
    }

    private void place(String orderId, String productId, int quantity, long unitPriceMinor) {
        OrderEvent event = mapper.toAvro(new OrderPlaced(UUID.randomUUID().toString(), orderId, 1, T0,
                "cust-1", List.of(new OrderLineItem(productId, quantity, unitPriceMinor))));
        orderEvents.pipeInput(orderId, event, T0);
    }

    private void pay(String orderId, long amountMinor) {
        OrderEvent event = mapper.toAvro(new OrderPaid(UUID.randomUUID().toString(), orderId, 2, T0, amountMinor));
        orderEvents.pipeInput(orderId, event, T0);
    }

    private static Product product(String id, String name, String category, long priceMinor) {
        return Product.newBuilder()
                .setProductId(id).setName(name).setCategory(category)
                .setUnitPriceMinor(priceMinor).setUpdatedAt(T0.toEpochMilli())
                .build();
    }

    private <T extends org.apache.avro.specific.SpecificRecord> SpecificAvroSerde<T> avroSerde() {
        SpecificAvroSerde<T> serde = new SpecificAvroSerde<>();
        serde.configure(Map.<String, Object>of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, SCHEMA_REGISTRY_URL), false);
        return serde;
    }
}

package net.rafaelinfante.eventstreaming.streams;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import net.rafaelinfante.eventstreaming.avro.OrderEvent;
import net.rafaelinfante.eventstreaming.avro.OrderEventType;
import net.rafaelinfante.eventstreaming.avro.OrderLine;
import net.rafaelinfante.eventstreaming.avro.Product;
import net.rafaelinfante.eventstreaming.config.Topics;
import net.rafaelinfante.eventstreaming.streams.model.EnrichedSale;
import net.rafaelinfante.eventstreaming.streams.model.LineSale;
import net.rafaelinfante.eventstreaming.streams.model.OrderSummary;
import net.rafaelinfante.eventstreaming.streams.model.ProductSales;
import net.rafaelinfante.eventstreaming.streams.model.RevenueBucket;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The read side. One source log, three materialized views:
 * <ul>
 *   <li>{@code order-summary-store} — current state per order, folded from the event log and served
 *       over REST via interactive queries (the low-latency counterpart to the MySQL projection).</li>
 *   <li>{@code revenue-window-store} — orders and revenue per one-minute tumbling window.</li>
 *   <li>{@code product-sales-store} — units sold per product, built by joining order lines against the
 *       compacted catalog (the products KTable) to enrich them with name and category.</li>
 * </ul>
 */
@Component
public class OrderStreamTopology {

    static final Duration REVENUE_WINDOW_SIZE = Duration.ofMinutes(1);
    static final String GLOBAL_KEY = "ALL";

    private final String schemaRegistryUrl;

    public OrderStreamTopology(@Value("${spring.kafka.properties.schema.registry.url}") String schemaRegistryUrl) {
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    @Autowired
    void register(StreamsBuilder builder) {
        buildTopology(builder);
    }

    public void buildTopology(StreamsBuilder builder) {
        Serde<String> stringSerde = Serdes.String();
        SpecificAvroSerde<OrderEvent> orderEventSerde = avroSerde();
        SpecificAvroSerde<Product> productSerde = avroSerde();
        Serde<OrderSummary> summarySerde = jsonSerde(OrderSummary.class);
        Serde<RevenueBucket> revenueSerde = jsonSerde(RevenueBucket.class);
        Serde<EnrichedSale> enrichedSerde = jsonSerde(EnrichedSale.class);
        Serde<ProductSales> productSalesSerde = jsonSerde(ProductSales.class);

        KStream<String, OrderEvent> events = builder.stream(
                Topics.ORDER_EVENTS, Consumed.with(stringSerde, orderEventSerde));

        events.groupByKey(Grouped.with(stringSerde, orderEventSerde))
                .aggregate(OrderSummary::empty,
                        (orderId, event, summary) -> summary.apply(event),
                        Materialized.<String, OrderSummary, KeyValueStore<Bytes, byte[]>>as(StoreNames.ORDER_SUMMARY)
                                .withKeySerde(stringSerde).withValueSerde(summarySerde));

        KStream<String, OrderEvent> placed =
                events.filter((orderId, event) -> event.getType() == OrderEventType.PLACED);

        placed.map((orderId, event) -> KeyValue.pair(GLOBAL_KEY, orderTotalMinor(event)))
                .groupByKey(Grouped.with(stringSerde, Serdes.Long()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(REVENUE_WINDOW_SIZE))
                .aggregate(RevenueBucket::empty,
                        (key, amountMinor, bucket) -> bucket.add(amountMinor),
                        Materialized.<String, RevenueBucket, WindowStore<Bytes, byte[]>>as(StoreNames.REVENUE_WINDOW)
                                .withKeySerde(stringSerde).withValueSerde(revenueSerde));

        // A GlobalKTable is fully loaded before processing starts and is not co-partition sensitive,
        // so enrichment never depends on consume ordering — including when the order log is replayed
        // from the start before the catalog has been re-seeded.
        GlobalKTable<String, Product> products = builder.globalTable(
                Topics.PRODUCTS, Consumed.with(stringSerde, productSerde));

        placed.flatMap((orderId, event) -> toLineSales(event))
                .join(products,
                        (productId, line) -> productId,
                        (line, product) -> new EnrichedSale(product.getName(), product.getCategory(),
                                line.quantity(), line.amountMinor()))
                .groupByKey(Grouped.with(stringSerde, enrichedSerde))
                .aggregate(ProductSales::empty,
                        (productId, sale, acc) -> acc.add(productId, sale),
                        Materialized.<String, ProductSales, KeyValueStore<Bytes, byte[]>>as(StoreNames.PRODUCT_SALES)
                                .withKeySerde(stringSerde).withValueSerde(productSalesSerde));
    }

    private static long orderTotalMinor(OrderEvent placed) {
        return placed.getLines().stream()
                .mapToLong(line -> line.getUnitPriceMinor() * line.getQuantity())
                .sum();
    }

    private static List<KeyValue<String, LineSale>> toLineSales(OrderEvent placed) {
        List<KeyValue<String, LineSale>> out = new ArrayList<>();
        for (OrderLine line : placed.getLines()) {
            out.add(KeyValue.pair(line.getProductId(),
                    new LineSale(line.getQuantity(), line.getUnitPriceMinor() * line.getQuantity())));
        }
        return out;
    }

    private <T extends SpecificRecord> SpecificAvroSerde<T> avroSerde() {
        SpecificAvroSerde<T> serde = new SpecificAvroSerde<>();
        serde.configure(Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl), false);
        return serde;
    }

    private static <T> Serde<T> jsonSerde(Class<T> type) {
        JsonSerde<T> serde = new JsonSerde<>(type);
        serde.noTypeInfo();
        return serde;
    }
}

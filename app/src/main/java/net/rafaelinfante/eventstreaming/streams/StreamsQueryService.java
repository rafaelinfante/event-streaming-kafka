package net.rafaelinfante.eventstreaming.streams;

import net.rafaelinfante.eventstreaming.streams.model.OrderSummary;
import net.rafaelinfante.eventstreaming.streams.model.ProductSales;
import net.rafaelinfante.eventstreaming.streams.model.RevenueBucket;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreType;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/** Reads the Streams state stores directly (interactive queries) to serve the read-side REST API. */
@Service
public class StreamsQueryService {

    public record RevenueWindow(long windowStartEpochMs, long orderCount, long revenueMinor) {
    }

    private final StreamsBuilderFactoryBean streamsFactory;

    StreamsQueryService(StreamsBuilderFactoryBean streamsFactory) {
        this.streamsFactory = streamsFactory;
    }

    public Optional<OrderSummary> orderSummary(String orderId) {
        ReadOnlyKeyValueStore<String, OrderSummary> store =
                store(StoreNames.ORDER_SUMMARY, QueryableStoreTypes.keyValueStore());
        return Optional.ofNullable(store.get(orderId));
    }

    public List<ProductSales> productSales() {
        ReadOnlyKeyValueStore<String, ProductSales> store =
                store(StoreNames.PRODUCT_SALES, QueryableStoreTypes.keyValueStore());
        List<ProductSales> result = new ArrayList<>();
        try (KeyValueIterator<String, ProductSales> it = store.all()) {
            while (it.hasNext()) {
                result.add(it.next().value);
            }
        }
        result.sort(Comparator.comparingLong(ProductSales::revenueMinor).reversed());
        return result;
    }

    public List<RevenueWindow> revenue(Instant from, Instant to) {
        ReadOnlyWindowStore<String, RevenueBucket> store =
                store(StoreNames.REVENUE_WINDOW, QueryableStoreTypes.windowStore());
        List<RevenueWindow> result = new ArrayList<>();
        try (WindowStoreIterator<RevenueBucket> it = store.fetch(OrderStreamTopology.GLOBAL_KEY, from, to)) {
            while (it.hasNext()) {
                KeyValue<Long, RevenueBucket> entry = it.next();
                result.add(new RevenueWindow(entry.key, entry.value.orderCount(), entry.value.revenueMinor()));
            }
        }
        return result;
    }

    private <T> T store(String name, QueryableStoreType<T> type) {
        KafkaStreams streams = streamsFactory.getKafkaStreams();
        if (streams == null || streams.state() != KafkaStreams.State.RUNNING) {
            throw new StreamsNotReadyException("Stream store '" + name + "' is not ready yet");
        }
        try {
            return streams.store(StoreQueryParameters.fromNameAndType(name, type));
        } catch (InvalidStateStoreException e) {
            throw new StreamsNotReadyException("Stream store '" + name + "' is rebalancing");
        }
    }
}

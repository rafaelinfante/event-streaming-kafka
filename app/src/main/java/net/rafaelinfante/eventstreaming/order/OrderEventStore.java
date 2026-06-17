package net.rafaelinfante.eventstreaming.order;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import net.rafaelinfante.eventstreaming.avro.OrderEvent;
import net.rafaelinfante.eventstreaming.config.Topics;
import net.rafaelinfante.eventstreaming.order.domain.Order;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

/**
 * Kafka-backed event store for the order aggregate.
 *
 * <p>The {@code orders.events} log is the source of truth. On startup this replays the log from the
 * beginning to rebuild an in-memory snapshot of each aggregate, then tails new events. Commands are
 * handled under a per-order lock: decide against the current snapshot, append the resulting events
 * inside one Kafka transaction, then fold them in. Replay and the command path apply events
 * idempotently by version, so a redelivered event is never applied twice.
 *
 * <p>A single instance is the single writer for every order. Scaling out keeps that invariant by
 * partition affinity: the consumer group splits {@code orders.events} partitions across instances,
 * so each order (keyed by id) has exactly one owner. Commands would then be routed to that owner.
 */
@Component
public class OrderEventStore implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OrderEventStore.class);
    private static final Duration CATCH_UP_TIMEOUT = Duration.ofSeconds(30);

    private final KafkaTemplate<String, Object> transactionalKafkaTemplate;
    private final OrderEventAvroMapper mapper;
    private final String bootstrapServers;
    private final String schemaRegistryUrl;

    private final Map<String, Order> aggregates = new ConcurrentHashMap<>();
    private final Map<String, ReentrantLock> locks = new ConcurrentHashMap<>();
    private final CountDownLatch caughtUp = new CountDownLatch(1);

    private volatile boolean running;
    private KafkaConsumer<String, OrderEvent> consumer;
    private Thread worker;

    OrderEventStore(@Qualifier("transactionalKafkaTemplate") KafkaTemplate<String, Object> transactionalKafkaTemplate,
                    OrderEventAvroMapper mapper,
                    @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
                    @Value("${spring.kafka.properties.schema.registry.url}") String schemaRegistryUrl) {
        this.transactionalKafkaTemplate = transactionalKafkaTemplate;
        this.mapper = mapper;
        this.bootstrapServers = bootstrapServers;
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    /**
     * Run a command against the current state of an order. The decide function validates and returns
     * the events to append; nothing is published if it throws. Returns the post-append snapshot.
     */
    public OrderSnapshot handle(String orderId, Function<Order, List<OrderDomainEvent>> decide) {
        awaitCaughtUp();
        ReentrantLock lock = locks.computeIfAbsent(orderId, k -> new ReentrantLock());
        lock.lock();
        try {
            Order order = aggregates.computeIfAbsent(orderId, Order::emptyFor);
            List<OrderDomainEvent> events = decide.apply(order);
            transactionalKafkaTemplate.executeInTransaction(t -> {
                for (OrderDomainEvent event : events) {
                    t.send(Topics.ORDER_EVENTS, orderId, mapper.toAvro(event));
                }
                return null;
            });
            events.forEach(event -> applyIfNext(order, event));
            return OrderSnapshot.of(order);
        } finally {
            lock.unlock();
        }
    }

    private void applyFromLog(OrderEvent avro) {
        String orderId = avro.getOrderId();
        ReentrantLock lock = locks.computeIfAbsent(orderId, k -> new ReentrantLock());
        lock.lock();
        try {
            Order order = aggregates.computeIfAbsent(orderId, Order::emptyFor);
            applyIfNext(order, mapper.toDomain(avro));
        } finally {
            lock.unlock();
        }
    }

    private void applyIfNext(Order order, OrderDomainEvent event) {
        if (event.version() == order.version() + 1) {
            order.apply(event);
        }
    }

    private void awaitCaughtUp() {
        try {
            if (!caughtUp.await(CATCH_UP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("Event store has not finished replaying the order log");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for the order log to replay", e);
        }
    }

    @Override
    public void start() {
        running = true;
        consumer = new KafkaConsumer<>(consumerProps());
        worker = new Thread(this::runLoop, "order-event-store");
        worker.start();
    }

    private void runLoop() {
        consumer.subscribe(List.of(Topics.ORDER_EVENTS), new SeekToBeginning());
        while (running) {
            try {
                ConsumerRecords<String, OrderEvent> records = consumer.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, OrderEvent> record : records) {
                    if (record.value() != null) {
                        applyFromLog(record.value());
                    }
                }
                if (caughtUp.getCount() > 0) {
                    signalIfAtEnd();
                }
            } catch (WakeupException expected) {
                break; // stop() asked us to exit
            } catch (RuntimeException e) {
                // A transient fault must not silently kill the only writer's consumer; log, back off
                // and let the next poll recover (the catch-up latch is released once we reach the end).
                log.error("Order event store poll failed; retrying", e);
                pause(Duration.ofSeconds(1));
            }
        }
        consumer.close();
    }

    private void pause(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void signalIfAtEnd() {
        Collection<TopicPartition> assigned = consumer.assignment();
        if (assigned.isEmpty()) {
            return;
        }
        Map<TopicPartition, Long> endOffsets = consumer.endOffsets(assigned);
        boolean atEnd = assigned.stream().allMatch(tp -> consumer.position(tp) >= endOffsets.get(tp));
        if (atEnd) {
            caughtUp.countDown();
            log.info("Order event store caught up; {} aggregate(s) rebuilt", aggregates.size());
        }
    }

    @Override
    public void stop() {
        running = false;
        if (consumer != null) {
            consumer.wakeup();
        }
        if (worker != null) {
            try {
                worker.join(TimeUnit.SECONDS.toMillis(10));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        // Start before the listener containers and web layer so commands never race the replay.
        return Integer.MIN_VALUE + 100;
    }

    private Map<String, Object> consumerProps() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-event-store");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return props;
    }

    /** Always rebuild from the start of the log; committed group offsets are irrelevant here. */
    private final class SeekToBeginning implements ConsumerRebalanceListener {
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            consumer.seekToBeginning(partitions);
        }
    }
}

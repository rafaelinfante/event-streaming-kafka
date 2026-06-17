package net.rafaelinfante.eventstreaming.overview;

import net.rafaelinfante.eventstreaming.avro.InventoryEvent;
import net.rafaelinfante.eventstreaming.avro.InventoryEventType;
import net.rafaelinfante.eventstreaming.avro.OrderEvent;
import net.rafaelinfante.eventstreaming.config.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;

/** Lightweight in-memory tallies of the inventory reactions and dead-letters, for the dashboard. */
@Component
public class LiveCounters {

    public record DeadLetterEntry(String orderId, String type, String reason, long atEpochMs) {
    }

    private static final int MAX_RECENT = 25;

    private final AtomicLong reserved = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong deadLettered = new AtomicLong();
    private final Deque<DeadLetterEntry> recentDeadLetters = new ConcurrentLinkedDeque<>();

    @KafkaListener(topics = Topics.INVENTORY_EVENTS, groupId = "overview-inventory")
    void onInventory(InventoryEvent event) {
        if (event.getType() == InventoryEventType.RESERVED) {
            reserved.incrementAndGet();
        } else {
            rejected.incrementAndGet();
        }
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS_DLT, groupId = "overview-dlt")
    void onDeadLetter(ConsumerRecord<String, OrderEvent> record) {
        deadLettered.incrementAndGet();
        String type = record.value() == null ? "?" : record.value().getType().name();
        recentDeadLetters.addFirst(new DeadLetterEntry(
                record.key(), type, exceptionMessage(record), Instant.now().toEpochMilli()));
        while (recentDeadLetters.size() > MAX_RECENT) {
            recentDeadLetters.removeLast();
        }
    }

    public long reserved() {
        return reserved.get();
    }

    public long rejected() {
        return rejected.get();
    }

    public long deadLettered() {
        return deadLettered.get();
    }

    public List<DeadLetterEntry> recentDeadLetters() {
        return new ArrayList<>(recentDeadLetters);
    }

    private static String exceptionMessage(ConsumerRecord<?, ?> record) {
        Header header = record.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_MESSAGE);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}

package net.rafaelinfante.eventstreaming.inventory;

import net.rafaelinfante.eventstreaming.avro.InventoryEvent;
import net.rafaelinfante.eventstreaming.avro.InventoryEventType;
import net.rafaelinfante.eventstreaming.avro.OrderEvent;
import net.rafaelinfante.eventstreaming.avro.OrderEventType;
import net.rafaelinfante.eventstreaming.config.Topics;
import net.rafaelinfante.eventstreaming.inventory.InventoryService.Outcome;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * Reacts to placed orders by reserving stock. Success and business rejection produce an
 * {@code inventory.events} record; an unknown product propagates out and the error handler routes
 * the offending order event to the dead-letter topic.
 */
@Component
public class InventoryConsumer {

    private final InventoryService inventory;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    InventoryConsumer(InventoryService inventory, KafkaTemplate<String, Object> kafkaTemplate) {
        this.inventory = inventory;
        this.kafkaTemplate = kafkaTemplate;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS, groupId = "inventory")
    public void on(OrderEvent event) {
        if (event.getType() != OrderEventType.PLACED) {
            return;
        }
        Outcome outcome = inventory.reserve(event);
        switch (outcome.status()) {
            case RESERVED -> publish(event.getOrderId(), InventoryEventType.RESERVED, null);
            case REJECTED -> publish(event.getOrderId(), InventoryEventType.REJECTED, outcome.reason());
            case ALREADY_PROCESSED -> {
            }
        }
    }

    private void publish(String orderId, InventoryEventType type, String reason) {
        InventoryEvent event = InventoryEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setOrderId(orderId)
                .setType(type)
                .setReason(reason)
                .setOccurredAt(Instant.now().toEpochMilli())
                .build();
        kafkaTemplate.send(Topics.INVENTORY_EVENTS, orderId, event);
    }
}

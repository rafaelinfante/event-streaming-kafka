package net.rafaelinfante.eventstreaming.readmodel;

import net.rafaelinfante.eventstreaming.avro.OrderEvent;
import net.rafaelinfante.eventstreaming.config.Topics;
import net.rafaelinfante.eventstreaming.readmodel.entity.OrderEventRecordEntity;
import net.rafaelinfante.eventstreaming.readmodel.entity.OrderReadModelEntity;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * Projects the order event log into the durable MySQL read model. Idempotent by version: an event
 * whose version is not strictly ahead of the stored state has already been applied and is ignored,
 * so at-least-once redelivery never double-counts.
 */
@Component
public class OrderProjection {

    private final OrderReadModelRepository readModel;
    private final OrderEventLogRepository eventLog;

    OrderProjection(OrderReadModelRepository readModel, OrderEventLogRepository eventLog) {
        this.readModel = readModel;
        this.eventLog = eventLog;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS, groupId = "order-projection")
    @Transactional
    public void on(OrderEvent event) {
        OrderReadModelEntity entity = readModel.findById(event.getOrderId())
                .orElseGet(() -> OrderReadModelEntity.newFor(event.getOrderId()));

        if (event.getVersion() <= entity.getVersion()) {
            return;
        }

        entity.apply(event);
        readModel.save(entity);
        eventLog.save(new OrderEventRecordEntity(event.getOrderId(), event.getVersion(),
                event.getType().name(), Instant.ofEpochMilli(event.getOccurredAt())));
    }
}

package net.rafaelinfante.eventstreaming.order;

import net.rafaelinfante.eventstreaming.avro.OrderEvent;
import net.rafaelinfante.eventstreaming.avro.OrderEventType;
import net.rafaelinfante.eventstreaming.avro.OrderLine;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent.OrderCancelled;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent.OrderPaid;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent.OrderPlaced;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent.OrderShipped;
import net.rafaelinfante.eventstreaming.order.domain.OrderLineItem;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

/** Translates between the pure domain events and the Avro record on the wire. */
@Component
public class OrderEventAvroMapper {

    public OrderEvent toAvro(OrderDomainEvent event) {
        OrderEvent.Builder builder = OrderEvent.newBuilder()
                .setEventId(event.eventId())
                .setOrderId(event.orderId())
                .setVersion(event.version())
                .setOccurredAt(event.occurredAt().toEpochMilli());

        switch (event) {
            case OrderPlaced e -> builder
                    .setType(OrderEventType.PLACED)
                    .setCustomerId(e.customerId())
                    .setLines(e.lines().stream().map(this::toAvroLine).toList());
            case OrderPaid e -> builder
                    .setType(OrderEventType.PAID)
                    .setAmountMinor(e.amountMinor());
            case OrderShipped e -> builder
                    .setType(OrderEventType.SHIPPED)
                    .setCarrier(e.carrier());
            case OrderCancelled e -> builder
                    .setType(OrderEventType.CANCELLED)
                    .setReason(e.reason());
        }
        return builder.build();
    }

    public OrderDomainEvent toDomain(OrderEvent avro) {
        String eventId = avro.getEventId();
        String orderId = avro.getOrderId();
        int version = avro.getVersion();
        Instant occurredAt = Instant.ofEpochMilli(avro.getOccurredAt());

        return switch (avro.getType()) {
            case PLACED -> new OrderPlaced(eventId, orderId, version, occurredAt,
                    avro.getCustomerId(), toDomainLines(avro.getLines()));
            case PAID -> new OrderPaid(eventId, orderId, version, occurredAt, avro.getAmountMinor());
            case SHIPPED -> new OrderShipped(eventId, orderId, version, occurredAt, avro.getCarrier());
            case CANCELLED -> new OrderCancelled(eventId, orderId, version, occurredAt, avro.getReason());
        };
    }

    private OrderLine toAvroLine(OrderLineItem line) {
        return OrderLine.newBuilder()
                .setProductId(line.productId())
                .setQuantity(line.quantity())
                .setUnitPriceMinor(line.unitPriceMinor())
                .build();
    }

    private List<OrderLineItem> toDomainLines(List<OrderLine> lines) {
        return lines.stream()
                .map(l -> new OrderLineItem(l.getProductId(), l.getQuantity(), l.getUnitPriceMinor()))
                .toList();
    }
}

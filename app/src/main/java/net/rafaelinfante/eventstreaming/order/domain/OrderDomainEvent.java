package net.rafaelinfante.eventstreaming.order.domain;

import java.time.Instant;
import java.util.List;

/**
 * The events an order aggregate emits. They are the source of truth: current state is a fold
 * over these. The sealed hierarchy lets {@link Order#apply} switch exhaustively without a default.
 */
public sealed interface OrderDomainEvent
        permits OrderDomainEvent.OrderPlaced,
                OrderDomainEvent.OrderPaid,
                OrderDomainEvent.OrderShipped,
                OrderDomainEvent.OrderCancelled {

    String eventId();

    String orderId();

    int version();

    Instant occurredAt();

    record OrderPlaced(String eventId, String orderId, int version, Instant occurredAt,
                       String customerId, List<OrderLineItem> lines) implements OrderDomainEvent {
    }

    record OrderPaid(String eventId, String orderId, int version, Instant occurredAt,
                     long amountMinor) implements OrderDomainEvent {
    }

    record OrderShipped(String eventId, String orderId, int version, Instant occurredAt,
                        String carrier) implements OrderDomainEvent {
    }

    record OrderCancelled(String eventId, String orderId, int version, Instant occurredAt,
                          String reason) implements OrderDomainEvent {
    }
}

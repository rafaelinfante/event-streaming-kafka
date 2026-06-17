package net.rafaelinfante.eventstreaming.streams.model;

import net.rafaelinfante.eventstreaming.avro.OrderEvent;
import net.rafaelinfante.eventstreaming.avro.OrderLine;

/** Materialized current state of an order, folded by the Streams topology and served via interactive queries. */
public record OrderSummary(String orderId, String status, String customerId,
                           int itemCount, long totalMinor,
                           long placedAtEpochMs, long updatedAtEpochMs) {

    public static OrderSummary empty() {
        return new OrderSummary(null, "NEW", null, 0, 0L, 0L, 0L);
    }

    public OrderSummary apply(OrderEvent event) {
        long ts = event.getOccurredAt();
        return switch (event.getType()) {
            case PLACED -> new OrderSummary(
                    event.getOrderId(), "PLACED", event.getCustomerId(),
                    event.getLines().stream().mapToInt(OrderLine::getQuantity).sum(),
                    event.getLines().stream().mapToLong(l -> l.getUnitPriceMinor() * l.getQuantity()).sum(),
                    ts, ts);
            case PAID -> withStatus("PAID", ts);
            case SHIPPED -> withStatus("SHIPPED", ts);
            case CANCELLED -> withStatus("CANCELLED", ts);
        };
    }

    private OrderSummary withStatus(String newStatus, long ts) {
        return new OrderSummary(orderId, newStatus, customerId, itemCount, totalMinor, placedAtEpochMs, ts);
    }
}

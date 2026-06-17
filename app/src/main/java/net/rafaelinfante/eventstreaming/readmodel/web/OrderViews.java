package net.rafaelinfante.eventstreaming.readmodel.web;

import java.time.Instant;

public final class OrderViews {

    private OrderViews() {
    }

    public record OrderView(String orderId, int version, String status, String customerId,
                            int itemCount, long totalMinor, Instant placedAt, Instant updatedAt) {
    }

    public record OrderEventView(int version, String type, Instant occurredAt) {
    }
}

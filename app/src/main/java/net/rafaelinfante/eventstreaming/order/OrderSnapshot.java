package net.rafaelinfante.eventstreaming.order;

import net.rafaelinfante.eventstreaming.order.domain.Order;
import net.rafaelinfante.eventstreaming.order.domain.OrderStatus;

public record OrderSnapshot(String orderId, int version, OrderStatus status, String customerId, long totalMinor) {

    static OrderSnapshot of(Order order) {
        return new OrderSnapshot(order.orderId(), order.version(), order.status(),
                order.customerId(), order.totalMinor());
    }
}

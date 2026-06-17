package net.rafaelinfante.eventstreaming.order.domain;

import java.util.List;

public sealed interface OrderCommand
        permits OrderCommand.PlaceOrder,
                OrderCommand.PayOrder,
                OrderCommand.ShipOrder,
                OrderCommand.CancelOrder {

    String orderId();

    record PlaceOrder(String orderId, String customerId, List<OrderLineItem> lines) implements OrderCommand {
    }

    record PayOrder(String orderId) implements OrderCommand {
    }

    record ShipOrder(String orderId, String carrier) implements OrderCommand {
    }

    record CancelOrder(String orderId, String reason) implements OrderCommand {
    }
}

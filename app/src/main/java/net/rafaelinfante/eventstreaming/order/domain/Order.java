package net.rafaelinfante.eventstreaming.order.domain;

import net.rafaelinfante.eventstreaming.order.domain.OrderCommand.CancelOrder;
import net.rafaelinfante.eventstreaming.order.domain.OrderCommand.PayOrder;
import net.rafaelinfante.eventstreaming.order.domain.OrderCommand.PlaceOrder;
import net.rafaelinfante.eventstreaming.order.domain.OrderCommand.ShipOrder;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent.OrderCancelled;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent.OrderPaid;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent.OrderPlaced;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent.OrderShipped;
import net.rafaelinfante.eventstreaming.order.domain.OrderExceptions.IllegalOrderTransition;
import net.rafaelinfante.eventstreaming.order.domain.OrderExceptions.InvalidCommand;
import net.rafaelinfante.eventstreaming.order.domain.OrderExceptions.OrderNotFound;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Event-sourced order aggregate. Command methods validate against current state and return the
 * event(s) to append; they do not mutate. {@link #apply} folds an event into state and is the
 * only place state changes, so the same code path rebuilds an order from the log on replay.
 */
public final class Order {

    private final String orderId;
    private int version;
    private OrderStatus status = OrderStatus.NEW;
    private String customerId;
    private List<OrderLineItem> lines = List.of();
    private long totalMinor;

    private Order(String orderId) {
        this.orderId = orderId;
    }

    public static Order emptyFor(String orderId) {
        return new Order(orderId);
    }

    public List<OrderDomainEvent> place(PlaceOrder cmd) {
        if (status != OrderStatus.NEW) {
            throw new IllegalOrderTransition("Order " + orderId + " is already placed");
        }
        if (cmd.lines() == null || cmd.lines().isEmpty()) {
            throw new InvalidCommand("An order needs at least one line");
        }
        for (OrderLineItem line : cmd.lines()) {
            if (line.quantity() <= 0) {
                throw new InvalidCommand("Line quantity must be positive for product " + line.productId());
            }
            if (line.unitPriceMinor() < 0) {
                throw new InvalidCommand("Line price cannot be negative for product " + line.productId());
            }
        }
        return List.of(new OrderPlaced(newEventId(), orderId, version + 1, Instant.now(),
                cmd.customerId(), List.copyOf(cmd.lines())));
    }

    public List<OrderDomainEvent> pay(PayOrder cmd) {
        requireExists();
        if (status != OrderStatus.PLACED) {
            throw new IllegalOrderTransition("Only a placed order can be paid (was " + status + ")");
        }
        return List.of(new OrderPaid(newEventId(), orderId, version + 1, Instant.now(), totalMinor));
    }

    public List<OrderDomainEvent> ship(ShipOrder cmd) {
        requireExists();
        if (status != OrderStatus.PAID) {
            throw new IllegalOrderTransition("Only a paid order can ship (was " + status + ")");
        }
        return List.of(new OrderShipped(newEventId(), orderId, version + 1, Instant.now(), cmd.carrier()));
    }

    public List<OrderDomainEvent> cancel(CancelOrder cmd) {
        requireExists();
        if (status != OrderStatus.PLACED && status != OrderStatus.PAID) {
            throw new IllegalOrderTransition("A " + status + " order cannot be cancelled");
        }
        return List.of(new OrderCancelled(newEventId(), orderId, version + 1, Instant.now(), cmd.reason()));
    }

    public void apply(OrderDomainEvent event) {
        switch (event) {
            case OrderPlaced e -> {
                this.customerId = e.customerId();
                this.lines = List.copyOf(e.lines());
                this.totalMinor = e.lines().stream().mapToLong(OrderLineItem::lineTotalMinor).sum();
                this.status = OrderStatus.PLACED;
            }
            case OrderPaid ignored -> this.status = OrderStatus.PAID;
            case OrderShipped ignored -> this.status = OrderStatus.SHIPPED;
            case OrderCancelled ignored -> this.status = OrderStatus.CANCELLED;
        }
        this.version = event.version();
    }

    private void requireExists() {
        if (status == OrderStatus.NEW) {
            throw new OrderNotFound(orderId);
        }
    }

    private static String newEventId() {
        return UUID.randomUUID().toString();
    }

    public String orderId() {
        return orderId;
    }

    public int version() {
        return version;
    }

    public OrderStatus status() {
        return status;
    }

    public String customerId() {
        return customerId;
    }

    public List<OrderLineItem> lines() {
        return new ArrayList<>(lines);
    }

    public long totalMinor() {
        return totalMinor;
    }
}

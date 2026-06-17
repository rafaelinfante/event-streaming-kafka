package net.rafaelinfante.eventstreaming.order.domain;

import net.rafaelinfante.eventstreaming.order.domain.OrderCommand.CancelOrder;
import net.rafaelinfante.eventstreaming.order.domain.OrderCommand.PayOrder;
import net.rafaelinfante.eventstreaming.order.domain.OrderCommand.PlaceOrder;
import net.rafaelinfante.eventstreaming.order.domain.OrderCommand.ShipOrder;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent.OrderPaid;
import net.rafaelinfante.eventstreaming.order.domain.OrderDomainEvent.OrderPlaced;
import net.rafaelinfante.eventstreaming.order.domain.OrderExceptions.IllegalOrderTransition;
import net.rafaelinfante.eventstreaming.order.domain.OrderExceptions.InvalidCommand;
import net.rafaelinfante.eventstreaming.order.domain.OrderExceptions.OrderNotFound;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderTest {

    private static final String ORDER_ID = "order-1";

    private static List<OrderLineItem> twoChairs() {
        return List.of(new OrderLineItem("SKU-1001", 2, 28900));
    }

    private Order placedOrder() {
        Order order = Order.emptyFor(ORDER_ID);
        order.place(new PlaceOrder(ORDER_ID, "cust-7", twoChairs())).forEach(order::apply);
        return order;
    }

    @Test
    void placing_emits_a_versioned_event_and_totals_the_lines() {
        Order order = Order.emptyFor(ORDER_ID);

        List<OrderDomainEvent> events = order.place(new PlaceOrder(ORDER_ID, "cust-7", twoChairs()));

        assertThat(events).singleElement().isInstanceOfSatisfying(OrderPlaced.class, e -> {
            assertThat(e.version()).isEqualTo(1);
            assertThat(e.customerId()).isEqualTo("cust-7");
        });
        events.forEach(order::apply);
        assertThat(order.status()).isEqualTo(OrderStatus.PLACED);
        assertThat(order.version()).isEqualTo(1);
        assertThat(order.totalMinor()).isEqualTo(57800);
    }

    @Test
    void placing_twice_is_rejected() {
        Order order = placedOrder();

        assertThatThrownBy(() -> order.place(new PlaceOrder(ORDER_ID, "cust-7", twoChairs())))
                .isInstanceOf(IllegalOrderTransition.class);
    }

    @Test
    void placing_without_lines_is_rejected() {
        Order order = Order.emptyFor(ORDER_ID);

        assertThatThrownBy(() -> order.place(new PlaceOrder(ORDER_ID, "cust-7", List.of())))
                .isInstanceOf(InvalidCommand.class);
    }

    @Test
    void paying_a_placed_order_charges_the_order_total() {
        Order order = placedOrder();

        List<OrderDomainEvent> events = order.pay(new PayOrder(ORDER_ID));

        assertThat(events).singleElement().isInstanceOfSatisfying(OrderPaid.class, e -> {
            assertThat(e.version()).isEqualTo(2);
            assertThat(e.amountMinor()).isEqualTo(57800);
        });
    }

    @Test
    void paying_an_unknown_order_is_not_found() {
        Order order = Order.emptyFor(ORDER_ID);

        assertThatThrownBy(() -> order.pay(new PayOrder(ORDER_ID)))
                .isInstanceOf(OrderNotFound.class);
    }

    @Test
    void shipping_requires_payment_first() {
        Order order = placedOrder();

        assertThatThrownBy(() -> order.ship(new ShipOrder(ORDER_ID, "DHL")))
                .isInstanceOf(IllegalOrderTransition.class);
    }

    @Test
    void full_lifecycle_advances_through_each_status() {
        Order order = placedOrder();
        order.pay(new PayOrder(ORDER_ID)).forEach(order::apply);
        order.ship(new ShipOrder(ORDER_ID, "DHL")).forEach(order::apply);

        assertThat(order.status()).isEqualTo(OrderStatus.SHIPPED);
        assertThat(order.version()).isEqualTo(3);
    }

    @Test
    void a_shipped_order_cannot_be_cancelled() {
        Order order = placedOrder();
        order.pay(new PayOrder(ORDER_ID)).forEach(order::apply);
        order.ship(new ShipOrder(ORDER_ID, "DHL")).forEach(order::apply);

        assertThatThrownBy(() -> order.cancel(new CancelOrder(ORDER_ID, "changed mind")))
                .isInstanceOf(IllegalOrderTransition.class);
    }

    @Test
    void a_placed_order_can_be_cancelled() {
        Order order = placedOrder();

        order.cancel(new CancelOrder(ORDER_ID, "changed mind")).forEach(order::apply);

        assertThat(order.status()).isEqualTo(OrderStatus.CANCELLED);
    }
}

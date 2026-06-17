package net.rafaelinfante.eventstreaming.order;

import net.rafaelinfante.eventstreaming.order.domain.OrderCommand.CancelOrder;
import net.rafaelinfante.eventstreaming.order.domain.OrderCommand.PayOrder;
import net.rafaelinfante.eventstreaming.order.domain.OrderCommand.PlaceOrder;
import net.rafaelinfante.eventstreaming.order.domain.OrderCommand.ShipOrder;
import net.rafaelinfante.eventstreaming.order.domain.OrderLineItem;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;

@Service
public class OrderCommandService {

    private final OrderEventStore eventStore;

    OrderCommandService(OrderEventStore eventStore) {
        this.eventStore = eventStore;
    }

    public OrderSnapshot place(String customerId, List<OrderLineItem> lines) {
        String orderId = UUID.randomUUID().toString();
        return eventStore.handle(orderId, order -> order.place(new PlaceOrder(orderId, customerId, lines)));
    }

    public OrderSnapshot pay(String orderId) {
        return eventStore.handle(orderId, order -> order.pay(new PayOrder(orderId)));
    }

    public OrderSnapshot ship(String orderId, String carrier) {
        return eventStore.handle(orderId, order -> order.ship(new ShipOrder(orderId, carrier)));
    }

    public OrderSnapshot cancel(String orderId, String reason) {
        return eventStore.handle(orderId, order -> order.cancel(new CancelOrder(orderId, reason)));
    }
}

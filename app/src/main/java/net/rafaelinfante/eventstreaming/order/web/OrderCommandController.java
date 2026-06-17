package net.rafaelinfante.eventstreaming.order.web;

import jakarta.validation.Valid;
import net.rafaelinfante.eventstreaming.order.OrderCommandService;
import net.rafaelinfante.eventstreaming.order.OrderSnapshot;
import net.rafaelinfante.eventstreaming.order.domain.OrderLineItem;
import net.rafaelinfante.eventstreaming.order.web.OrderRequests.Cancellation;
import net.rafaelinfante.eventstreaming.order.web.OrderRequests.OrderAck;
import net.rafaelinfante.eventstreaming.order.web.OrderRequests.PlaceOrder;
import net.rafaelinfante.eventstreaming.order.web.OrderRequests.Shipment;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

import java.net.URI;
import java.util.List;

@RestController
@RequestMapping("/api/orders")
class OrderCommandController {

    private final OrderCommandService commands;

    OrderCommandController(OrderCommandService commands) {
        this.commands = commands;
    }

    @PostMapping
    ResponseEntity<OrderAck> place(@Valid @RequestBody PlaceOrder request, UriComponentsBuilder uri) {
        List<OrderLineItem> lines = request.lines().stream()
                .map(l -> new OrderLineItem(l.productId(), l.quantity(), l.unitPriceMinor()))
                .toList();
        OrderSnapshot snapshot = commands.place(request.customerId(), lines);
        URI location = uri.path("/api/orders/{id}").build(snapshot.orderId());
        return ResponseEntity.created(location).body(ack(snapshot));
    }

    @PostMapping("/{id}/payment")
    ResponseEntity<OrderAck> pay(@PathVariable String id) {
        return accepted(commands.pay(id));
    }

    @PostMapping("/{id}/shipment")
    ResponseEntity<OrderAck> ship(@PathVariable String id, @Valid @RequestBody Shipment request) {
        return accepted(commands.ship(id, request.carrier()));
    }

    @PostMapping("/{id}/cancellation")
    ResponseEntity<OrderAck> cancel(@PathVariable String id, @RequestBody(required = false) Cancellation request) {
        String reason = request == null ? null : request.reason();
        return accepted(commands.cancel(id, reason));
    }

    private static ResponseEntity<OrderAck> accepted(OrderSnapshot snapshot) {
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(ack(snapshot));
    }

    private static OrderAck ack(OrderSnapshot snapshot) {
        return new OrderAck(snapshot.orderId(), snapshot.version(), snapshot.status().name());
    }
}

package net.rafaelinfante.eventstreaming.order.web;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;

import java.util.List;

public final class OrderRequests {

    private OrderRequests() {
    }

    public record PlaceOrder(@NotBlank String customerId, @NotEmpty @Valid List<Line> lines) {

        public record Line(@NotBlank String productId,
                           @Positive int quantity,
                           @PositiveOrZero long unitPriceMinor) {
        }
    }

    public record Shipment(@NotBlank String carrier) {
    }

    public record Cancellation(String reason) {
    }

    public record OrderAck(String orderId, int version, String status) {
    }
}

package net.rafaelinfante.eventstreaming.inventory;

import net.rafaelinfante.eventstreaming.avro.OrderEvent;
import net.rafaelinfante.eventstreaming.avro.OrderLine;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

@Service
public class InventoryService {

    public enum Status {RESERVED, REJECTED, ALREADY_PROCESSED}

    public record Outcome(Status status, String reason) {
        static Outcome reserved() {
            return new Outcome(Status.RESERVED, null);
        }

        static Outcome rejected(String reason) {
            return new Outcome(Status.REJECTED, reason);
        }

        static Outcome alreadyProcessed() {
            return new Outcome(Status.ALREADY_PROCESSED, null);
        }
    }

    private final InventoryRepository inventory;
    private final ReservationRepository reservations;

    InventoryService(InventoryRepository inventory, ReservationRepository reservations) {
        this.inventory = inventory;
        this.reservations = reservations;
    }

    /**
     * Reserves stock for a placed order. An unknown product is poison and throws; insufficient stock
     * is a normal business outcome and is reported, not thrown. The whole reservation is atomic.
     */
    @Transactional
    public Outcome reserve(OrderEvent placed) {
        if (reservations.existsById(placed.getOrderId())) {
            return Outcome.alreadyProcessed();
        }

        Map<String, Integer> needed = new LinkedHashMap<>();
        for (OrderLine line : placed.getLines()) {
            needed.merge(line.getProductId(), line.getQuantity(), Integer::sum);
        }

        for (Map.Entry<String, Integer> need : needed.entrySet()) {
            InventoryEntity stock = inventory.findById(need.getKey())
                    .orElseThrow(() -> new UnknownProductException(need.getKey()));
            if (stock.getAvailable() < need.getValue()) {
                return Outcome.rejected("Insufficient stock for " + need.getKey());
            }
        }

        needed.forEach((productId, quantity) ->
                inventory.findById(productId).orElseThrow().decrease(quantity));
        reservations.save(new ReservationEntity(placed.getOrderId(), Instant.now()));
        return Outcome.reserved();
    }
}

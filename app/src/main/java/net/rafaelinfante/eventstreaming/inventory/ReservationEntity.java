package net.rafaelinfante.eventstreaming.inventory;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/** One row per order whose stock was reserved, so redelivery of a placed event is a no-op. */
@Entity
@Table(name = "inventory_reservation")
public class ReservationEntity {

    @Id
    @Column(name = "order_id", length = 64)
    private String orderId;

    @Column(name = "reserved_at")
    private Instant reservedAt;

    protected ReservationEntity() {
    }

    public ReservationEntity(String orderId, Instant reservedAt) {
        this.orderId = orderId;
        this.reservedAt = reservedAt;
    }

    public String getOrderId() {
        return orderId;
    }
}

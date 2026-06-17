package net.rafaelinfante.eventstreaming.readmodel.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import net.rafaelinfante.eventstreaming.avro.OrderEvent;
import net.rafaelinfante.eventstreaming.avro.OrderLine;

import java.time.Instant;

/** Durable, SQL-queryable projection of an order's current state. */
@Entity
@Table(name = "order_read_model")
public class OrderReadModelEntity {

    @Id
    @Column(name = "order_id", length = 64)
    private String orderId;

    private int version;

    @Column(length = 16)
    private String status;

    @Column(name = "customer_id", length = 64)
    private String customerId;

    @Column(name = "item_count")
    private int itemCount;

    @Column(name = "total_minor")
    private long totalMinor;

    @Column(name = "placed_at")
    private Instant placedAt;

    @Column(name = "updated_at")
    private Instant updatedAt;

    protected OrderReadModelEntity() {
    }

    public static OrderReadModelEntity newFor(String orderId) {
        OrderReadModelEntity entity = new OrderReadModelEntity();
        entity.orderId = orderId;
        entity.status = "NEW";
        return entity;
    }

    public void apply(OrderEvent event) {
        switch (event.getType()) {
            case PLACED -> {
                this.status = "PLACED";
                this.customerId = event.getCustomerId();
                this.itemCount = event.getLines().stream().mapToInt(OrderLine::getQuantity).sum();
                this.totalMinor = event.getLines().stream()
                        .mapToLong(l -> l.getUnitPriceMinor() * l.getQuantity()).sum();
                this.placedAt = Instant.ofEpochMilli(event.getOccurredAt());
            }
            case PAID -> this.status = "PAID";
            case SHIPPED -> this.status = "SHIPPED";
            case CANCELLED -> this.status = "CANCELLED";
        }
        this.version = event.getVersion();
        this.updatedAt = Instant.ofEpochMilli(event.getOccurredAt());
    }

    public String getOrderId() {
        return orderId;
    }

    public int getVersion() {
        return version;
    }

    public String getStatus() {
        return status;
    }

    public String getCustomerId() {
        return customerId;
    }

    public int getItemCount() {
        return itemCount;
    }

    public long getTotalMinor() {
        return totalMinor;
    }

    public Instant getPlacedAt() {
        return placedAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}

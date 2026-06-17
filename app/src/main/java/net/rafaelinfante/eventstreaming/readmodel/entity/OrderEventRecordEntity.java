package net.rafaelinfante.eventstreaming.readmodel.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

import java.time.Instant;

/** Append-only history of order events, exposed so the event log is visible over REST. */
@Entity
@Table(name = "order_event_log",
        uniqueConstraints = @UniqueConstraint(name = "uk_order_version", columnNames = {"order_id", "version"}))
public class OrderEventRecordEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "order_id", length = 64, nullable = false)
    private String orderId;

    private int version;

    @Column(length = 16, nullable = false)
    private String type;

    @Column(name = "occurred_at", nullable = false)
    private Instant occurredAt;

    protected OrderEventRecordEntity() {
    }

    public OrderEventRecordEntity(String orderId, int version, String type, Instant occurredAt) {
        this.orderId = orderId;
        this.version = version;
        this.type = type;
        this.occurredAt = occurredAt;
    }

    public Long getId() {
        return id;
    }

    public String getOrderId() {
        return orderId;
    }

    public int getVersion() {
        return version;
    }

    public String getType() {
        return type;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }
}

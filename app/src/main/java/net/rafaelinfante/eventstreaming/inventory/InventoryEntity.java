package net.rafaelinfante.eventstreaming.inventory;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "inventory")
public class InventoryEntity {

    @Id
    @Column(name = "product_id", length = 64)
    private String productId;

    private int available;

    protected InventoryEntity() {
    }

    public InventoryEntity(String productId, int available) {
        this.productId = productId;
        this.available = available;
    }

    public void decrease(int quantity) {
        this.available -= quantity;
    }

    public String getProductId() {
        return productId;
    }

    public int getAvailable() {
        return available;
    }
}

package net.rafaelinfante.eventstreaming.catalog;

import net.rafaelinfante.eventstreaming.avro.Product;
import net.rafaelinfante.eventstreaming.config.Topics;
import net.rafaelinfante.eventstreaming.inventory.InventoryEntity;
import net.rafaelinfante.eventstreaming.inventory.InventoryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;

/**
 * Owns the demo catalog. On startup it seeds stock levels and publishes each product to the compacted
 * {@code products} topic, which the Streams topology reads as a KTable to enrich order lines.
 */
@Service
public class CatalogService {

    private static final Logger log = LoggerFactory.getLogger(CatalogService.class);

    private static final List<CatalogProduct> CATALOG = List.of(
            new CatalogProduct("SKU-1001", "ErgoFlex Office Chair", "Furniture", 28900, 2000),
            new CatalogProduct("SKU-1002", "Standing Desk 140cm", "Furniture", 41900, 1500),
            new CatalogProduct("SKU-2001", "27-inch 4K Monitor", "Electronics", 32900, 3000),
            new CatalogProduct("SKU-2002", "Mechanical Keyboard", "Electronics", 11900, 5000),
            new CatalogProduct("SKU-2003", "USB-C Docking Station", "Electronics", 18900, 4000),
            new CatalogProduct("SKU-3001", "Noise-Cancelling Headphones", "Audio", 24900, 3500),
            new CatalogProduct("SKU-3002", "Desk Microphone", "Audio", 13900, 2500),
            new CatalogProduct("SKU-4001", "Cold Brew Coffee Maker", "Kitchen", 7900, 6000));

    private final InventoryRepository inventory;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    CatalogService(InventoryRepository inventory, KafkaTemplate<String, Object> kafkaTemplate) {
        this.inventory = inventory;
        this.kafkaTemplate = kafkaTemplate;
    }

    public List<CatalogProduct> catalog() {
        return CATALOG;
    }

    @EventListener(ApplicationReadyEvent.class)
    void seed() {
        for (CatalogProduct product : CATALOG) {
            if (!inventory.existsById(product.productId())) {
                inventory.save(new InventoryEntity(product.productId(), product.initialStock()));
            }
            kafkaTemplate.send(Topics.PRODUCTS, product.productId(), toAvro(product));
        }
        log.info("Seeded catalog with {} products", CATALOG.size());
    }

    private static Product toAvro(CatalogProduct product) {
        return Product.newBuilder()
                .setProductId(product.productId())
                .setName(product.name())
                .setCategory(product.category())
                .setUnitPriceMinor(product.unitPriceMinor())
                .setUpdatedAt(Instant.now().toEpochMilli())
                .build();
    }
}

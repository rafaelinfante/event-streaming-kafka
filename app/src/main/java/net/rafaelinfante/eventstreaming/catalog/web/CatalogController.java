package net.rafaelinfante.eventstreaming.catalog.web;

import net.rafaelinfante.eventstreaming.catalog.CatalogProduct;
import net.rafaelinfante.eventstreaming.catalog.CatalogService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/** Exposes the demo catalog so clients (and the simulator) can place orders for real products. */
@RestController
class CatalogController {

    public record CatalogView(String productId, String name, String category, long unitPriceMinor) {
    }

    private final CatalogService catalog;

    CatalogController(CatalogService catalog) {
        this.catalog = catalog;
    }

    @GetMapping("/api/catalog")
    List<CatalogView> catalog() {
        return catalog.catalog().stream()
                .map(p -> new CatalogView(p.productId(), p.name(), p.category(), p.unitPriceMinor()))
                .toList();
    }
}

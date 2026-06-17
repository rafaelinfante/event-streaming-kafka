package net.rafaelinfante.eventstreaming.catalog;

public record CatalogProduct(String productId, String name, String category,
                             long unitPriceMinor, int initialStock) {
}

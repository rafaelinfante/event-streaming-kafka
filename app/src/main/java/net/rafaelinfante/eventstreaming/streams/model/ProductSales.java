package net.rafaelinfante.eventstreaming.streams.model;

/** Running units sold and revenue per catalog product, built from the order/catalog join. */
public record ProductSales(String productId, String name, String category, long unitsSold, long revenueMinor) {

    public static ProductSales empty() {
        return new ProductSales(null, null, null, 0L, 0L);
    }

    public ProductSales add(String productId, EnrichedSale sale) {
        return new ProductSales(productId, sale.name(), sale.category(),
                unitsSold + sale.quantity(), revenueMinor + sale.amountMinor());
    }
}

package net.rafaelinfante.eventstreaming.order.domain;

public record OrderLineItem(String productId, int quantity, long unitPriceMinor) {

    public long lineTotalMinor() {
        return unitPriceMinor * quantity;
    }
}

package net.rafaelinfante.eventstreaming.streams.model;

/** An order line after it has been joined with the catalog product it refers to. */
public record EnrichedSale(String name, String category, int quantity, long amountMinor) {
}

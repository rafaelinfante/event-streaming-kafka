package net.rafaelinfante.eventstreaming.streams.model;

/** One order line re-keyed by product id, before the catalog join. */
public record LineSale(int quantity, long amountMinor) {
}

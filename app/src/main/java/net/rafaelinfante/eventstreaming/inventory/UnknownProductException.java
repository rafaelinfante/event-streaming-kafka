package net.rafaelinfante.eventstreaming.inventory;

/**
 * An order line references a product the catalog has never seen. This is a data fault, not a
 * business outcome, so it is treated as poison and routed to the dead-letter topic.
 */
public class UnknownProductException extends RuntimeException {

    public UnknownProductException(String productId) {
        super("Unknown product: " + productId);
    }
}

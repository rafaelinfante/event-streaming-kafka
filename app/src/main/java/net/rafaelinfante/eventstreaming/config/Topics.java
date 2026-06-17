package net.rafaelinfante.eventstreaming.config;

public final class Topics {

    /** Append-only log of order domain events. The source of truth; keyed by orderId. */
    public static final String ORDER_EVENTS = "orders.events";

    /** Poison order events the inventory consumer could not process. */
    public static final String ORDER_EVENTS_DLT = "orders.events.DLT";

    /** Compacted catalog state, read back as a KTable to enrich order lines. */
    public static final String PRODUCTS = "products";

    /** Outcome of the inventory reaction (reserved / rejected). */
    public static final String INVENTORY_EVENTS = "inventory.events";

    private Topics() {
    }
}

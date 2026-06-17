package net.rafaelinfante.eventstreaming.streams.model;

/** Order count and revenue accumulated within one time window. */
public record RevenueBucket(long orderCount, long revenueMinor) {

    public static RevenueBucket empty() {
        return new RevenueBucket(0L, 0L);
    }

    public RevenueBucket add(long amountMinor) {
        return new RevenueBucket(orderCount + 1, revenueMinor + amountMinor);
    }
}

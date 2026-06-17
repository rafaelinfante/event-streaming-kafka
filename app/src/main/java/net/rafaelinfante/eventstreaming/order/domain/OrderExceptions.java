package net.rafaelinfante.eventstreaming.order.domain;

public final class OrderExceptions {

    private OrderExceptions() {
    }

    public static final class OrderNotFound extends RuntimeException {
        public OrderNotFound(String orderId) {
            super("Order not found: " + orderId);
        }
    }

    public static final class IllegalOrderTransition extends RuntimeException {
        public IllegalOrderTransition(String message) {
            super(message);
        }
    }

    public static final class InvalidCommand extends RuntimeException {
        public InvalidCommand(String message) {
            super(message);
        }
    }
}

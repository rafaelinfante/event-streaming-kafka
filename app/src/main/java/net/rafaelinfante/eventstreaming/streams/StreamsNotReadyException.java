package net.rafaelinfante.eventstreaming.streams;

/** Raised when a state store is queried before the stream threads are running (startup or rebalance). */
public class StreamsNotReadyException extends RuntimeException {

    public StreamsNotReadyException(String message) {
        super(message);
    }
}

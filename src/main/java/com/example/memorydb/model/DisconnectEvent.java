package com.example.memorydb.model;

import java.time.Duration;
import java.time.Instant;

public record DisconnectEvent(
    Instant disconnectTime,
    Instant reconnectTime,
    Duration duration
) {
    public static DisconnectEvent of(Instant disconnectTime, Instant reconnectTime) {
        return new DisconnectEvent(
            disconnectTime,
            reconnectTime,
            Duration.between(disconnectTime, reconnectTime)
        );
    }

    public double durationSeconds() {
        return duration.toMillis() / 1000.0;
    }

    @Override
    public String toString() {
        return String.format("%s -> %s (%.2fs)",
            disconnectTime, reconnectTime, durationSeconds());
    }
}

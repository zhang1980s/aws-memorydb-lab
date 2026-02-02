package com.example.memorydb.model;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

public record IoEvent(
    Instant timestamp,
    EventType type,
    boolean success,
    String errorType,
    String errorMessage
) {
    private static final DateTimeFormatter formatter =
        DateTimeFormatter.ofPattern("HH:mm:ss.SSS").withZone(ZoneId.systemDefault());

    public enum EventType {
        WRITE, READ
    }

    public static IoEvent success(EventType type) {
        return new IoEvent(Instant.now(), type, true, null, null);
    }

    public static IoEvent failure(EventType type, Exception e) {
        return new IoEvent(
            Instant.now(),
            type,
            false,
            e.getClass().getSimpleName(),
            truncateMessage(e.getMessage())
        );
    }

    private static String truncateMessage(String msg) {
        if (msg == null) return "null";
        if (msg.length() > 80) return msg.substring(0, 77) + "...";
        return msg;
    }

    public String formatTimestamp() {
        return formatter.format(timestamp);
    }

    @Override
    public String toString() {
        if (success) {
            return String.format("[%s] %s: OK", formatTimestamp(), type);
        } else {
            return String.format("[%s] %s: FAILED (%s)", formatTimestamp(), type, errorType);
        }
    }
}

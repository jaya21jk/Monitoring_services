package com.syniverse.monitoring.util;

import com.syniverse.monitoring.proto.MonitoringRecord;

public class LatencyCalculator {

    public static double calculateLatencyMs(MonitoringRecord record) {
        if (!record.hasSyniverseIngressTimestamp() || !record.hasEndTimestamp()) {
            return -1;
        }

        long ingressTimestampMs = toMilliseconds(
                record.getSyniverseIngressTimestamp().getSeconds(),
                record.getSyniverseIngressTimestamp().getNanos()
        );

        long eventTimestampMs = toMilliseconds(
                record.getEndTimestamp().getSeconds(),
                record.getEndTimestamp().getNanos()
        );

        return eventTimestampMs - ingressTimestampMs;
    }

    private static long toMilliseconds(long seconds, int nanos) {
        return seconds * 1000 + nanos / 1_000_000;
    }

    public static void logLatency(String messageId, double latencyMs) {
        System.out.println("krishna latency for messageId: " + messageId + " is : " + latencyMs);
    }

    public static void logNegativeLatency(double latencyMs, String recordTypeIndicator) {
        System.err.println("[WARN] Negative latency: " + latencyMs + "ms for " + recordTypeIndicator);
    }
}
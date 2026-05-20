package com.syniverse.monitoring.model;

import java.util.HashMap;
import java.util.Map;

public class LatencyMetrics {
    public String recordTypeIndicator;
    public String customerId;
    public String channelType;

    public long successCount = 0;
    public long failedCount = 0;
    public long retryableCount = 0;
    public long totalMessages = 0;
    public Map<String, Long> statusCounts = new HashMap<>();

    public long bucket_0_100ms = 0;
    public long bucket_100_500ms = 0;
    public long bucket_500_1000ms = 0;
    public long bucket_1000_5000ms = 0;
    public long bucket_above_5000ms = 0;
    public double latencySum = 0.0;
    public long latencyCount = 0;

    public void setDimensions(String recordTypeIndicator, String customerId, String channelType) {
        this.recordTypeIndicator = recordTypeIndicator;
        this.customerId = customerId;
        this.channelType = channelType;
    }

    public void incrementStatusCount(String status) {
        statusCounts.merge(status, 1L, Long::sum);
    }

    public void addToHistogram(double latencyMs) {
        latencySum += latencyMs;
        latencyCount++;

        if (latencyMs <= 100) {
            bucket_0_100ms++;
        } else if (latencyMs <= 500) {
            bucket_100_500ms++;
        } else if (latencyMs <= 1000) {
            bucket_500_1000ms++;
        } else if (latencyMs <= 5000) {
            bucket_1000_5000ms++;
        } else {
            bucket_above_5000ms++;
        }
    }

    @Override
    public String toString() {
        return "LatencyMetrics{" +
                "recordTypeIndicator='" + recordTypeIndicator + '\'' +
                ", customerId='" + customerId + '\'' +
                ", channelType='" + channelType + '\'' +
                ", successCount=" + successCount +
                ", failedCount=" + failedCount +
                ", retryableCount=" + retryableCount +
                ", totalMessages=" + totalMessages +
                ", statusCounts=" + statusCounts +
                ", bucket_0_100ms=" + bucket_0_100ms +
                ", bucket_100_500ms=" + bucket_100_500ms +
                ", bucket_500_1000ms=" + bucket_500_1000ms +
                ", bucket_1000_5000ms=" + bucket_1000_5000ms +
                ", bucket_above_5000ms=" + bucket_above_5000ms +
                ", latencySum=" + latencySum +
                ", latencyCount=" + latencyCount +
                '}';
    }
}
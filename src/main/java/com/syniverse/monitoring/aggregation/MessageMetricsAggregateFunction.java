package com.syniverse.monitoring.aggregation;

import com.syniverse.monitoring.model.LatencyMetrics;
import com.syniverse.monitoring.proto.MonitoringRecord;
import com.syniverse.monitoring.util.LatencyCalculator;
import org.apache.flink.api.common.functions.AggregateFunction;

import java.util.Map;

public class MessageMetricsAggregateFunction implements AggregateFunction<MonitoringRecord, LatencyMetrics, LatencyMetrics> {

    @Override
    public LatencyMetrics createAccumulator() {
        return new LatencyMetrics();
    }

    @Override
    public LatencyMetrics add(MonitoringRecord record, LatencyMetrics accumulator) {
        initializeAccumulatorIfNeeded(record, accumulator);

        accumulator.totalMessages++;
        processStatus(record, accumulator);
        processLatency(record, accumulator);

        return accumulator;
    }

    private void initializeAccumulatorIfNeeded(MonitoringRecord record, LatencyMetrics accumulator) {
        if (accumulator.customerId == null) {
            accumulator.setDimensions(
                    record.getRecordTypeIndicator(),
                    record.getCustomerId(),
                    record.getChannelType()
            );
        }
    }

    private void processStatus(MonitoringRecord record, LatencyMetrics accumulator) {
        String status = record.getStatus();
        if (status == null) return;

        accumulator.incrementStatusCount(status);

        if (status.equalsIgnoreCase("SUCCESS")) {
            accumulator.successCount++;
        } else if (status.equalsIgnoreCase("FATAL")) {
            accumulator.failedCount++;
        } else if (status.equalsIgnoreCase("RETRYABLE")) {
            accumulator.retryableCount++;
        }
    }

    private void processLatency(MonitoringRecord record, LatencyMetrics accumulator) {
        double latencyMs = LatencyCalculator.calculateLatencyMs(record);

        if (latencyMs < 0) {
            if (latencyMs != -1) {
                LatencyCalculator.logNegativeLatency(latencyMs, record.getRecordTypeIndicator());
            }
            return;
        }

        LatencyCalculator.logLatency(record.getMessageId(), latencyMs);
        accumulator.addToHistogram(latencyMs);
    }

    @Override
    public LatencyMetrics getResult(LatencyMetrics accumulator) {
        return accumulator;
    }

    @Override
    public LatencyMetrics merge(LatencyMetrics a, LatencyMetrics b) {
        if (a.customerId == null) {
            a.setDimensions(b.recordTypeIndicator, b.customerId, b.channelType);
        }

        mergeCounters(a, b);
        mergeHistograms(a, b);
        mergeStatusCounts(a, b);

        return a;
    }

    private void mergeCounters(LatencyMetrics a, LatencyMetrics b) {
        a.successCount += b.successCount;
        a.failedCount += b.failedCount;
        a.retryableCount += b.retryableCount;
        a.totalMessages += b.totalMessages;
    }

    private void mergeHistograms(LatencyMetrics a, LatencyMetrics b) {
        a.bucket_0_100ms += b.bucket_0_100ms;
        a.bucket_100_500ms += b.bucket_100_500ms;
        a.bucket_500_1000ms += b.bucket_500_1000ms;
        a.bucket_1000_5000ms += b.bucket_1000_5000ms;
        a.bucket_above_5000ms += b.bucket_above_5000ms;
        a.latencySum += b.latencySum;
        a.latencyCount += b.latencyCount;
    }

    private void mergeStatusCounts(LatencyMetrics a, LatencyMetrics b) {
        for (Map.Entry<String, Long> entry : b.statusCounts.entrySet()) {
            a.statusCounts.merge(entry.getKey(), entry.getValue(), Long::sum);
        }
    }
}
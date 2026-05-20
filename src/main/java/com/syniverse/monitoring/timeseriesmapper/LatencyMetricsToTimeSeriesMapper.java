package com.syniverse.monitoring.timeseriesmapper;

import com.syniverse.monitoring.model.LatencyMetrics;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.connector.prometheus.sink.PrometheusTimeSeries;
import org.apache.flink.util.Collector;

import java.util.Map;

/**
 * Maps LatencyMetrics to PrometheusTimeSeries.
 * Creates counter metrics and histogram metrics for latency distribution.
 */
public class LatencyMetricsToTimeSeriesMapper
        implements FlatMapFunction<LatencyMetrics, PrometheusTimeSeries> {

    private static final String RECORD_TYPE_INDICATOR = "syniverse_scg_mt_ingress";

    @Override
    public void flatMap(LatencyMetrics metrics, Collector<PrometheusTimeSeries> out) {
        System.out.println("Processing metrics for customer: " + metrics.customerId);

        long timestamp = System.currentTimeMillis();

        // ========== COUNTER METRICS ==========

        // Total messages count (without status dimension)
        out.collect(buildMetricWithoutStatus("messages_total_count",
                metrics.totalMessages, metrics, timestamp));

        // Messages count by status
        if (metrics.statusCounts != null && !metrics.statusCounts.isEmpty()) {
            for (Map.Entry<String, Long> entry : metrics.statusCounts.entrySet()) {
                String status = entry.getKey();
                long count = entry.getValue();

                out.collect(buildMetricWithStatus("messages_count_metrics",
                        count, metrics, status, timestamp));
            }
        } else {
            System.out.println("No status counts to process");
        }

        // ========== HISTOGRAM METRICS ==========

        // Only create histogram if we have latency data
        if (metrics.latencyCount > 0) {
            System.out.println(String.format("[HISTOGRAM] Creating histogram with %d observations, sum=%.2f",
                    metrics.latencyCount, metrics.latencySum));

            // Create cumulative histogram buckets (Prometheus requires cumulative counts)
            long cumulative = 0;

            // Bucket: le="100" (values <= 100ms)
            cumulative += metrics.bucket_0_100ms;
            out.collect(buildHistogramBucket("message_latency_ms_bucket",
                    cumulative, metrics, "100", timestamp));
            System.out.println(String.format("[HISTOGRAM] Bucket le=100: %d", cumulative));

            // Bucket: le="500" (values <= 500ms)
            cumulative += metrics.bucket_100_500ms;
            out.collect(buildHistogramBucket("message_latency_ms_bucket",
                    cumulative, metrics, "500", timestamp));
            System.out.println(String.format("[HISTOGRAM] Bucket le=500: %d", cumulative));

            // Bucket: le="1000" (values <= 1000ms)
            cumulative += metrics.bucket_500_1000ms;
            out.collect(buildHistogramBucket("message_latency_ms_bucket",
                    cumulative, metrics, "1000", timestamp));
            System.out.println(String.format("[HISTOGRAM] Bucket le=1000: %d", cumulative));

            // Bucket: le="5000" (values <= 5000ms)
            cumulative += metrics.bucket_1000_5000ms;
            out.collect(buildHistogramBucket("message_latency_ms_bucket",
                    cumulative, metrics, "5000", timestamp));
            System.out.println(String.format("[HISTOGRAM] Bucket le=5000: %d", cumulative));

            // Bucket: le="+Inf" (all values)
            cumulative += metrics.bucket_above_5000ms;
            out.collect(buildHistogramBucket("message_latency_ms_bucket",
                    cumulative, metrics, "+Inf", timestamp));
            System.out.println(String.format("[HISTOGRAM] Bucket le=+Inf: %d", cumulative));

            // Histogram sum (total of all latency values in milliseconds)
            out.collect(buildMetricWithoutStatus("message_latency_ms_sum",
                    metrics.latencySum, metrics, timestamp));
            System.out.println(String.format("[HISTOGRAM] Sum: %.2f", metrics.latencySum));

            // Histogram count (total number of observations)
            out.collect(buildMetricWithoutStatus("message_latency_ms_count",
                    metrics.latencyCount, metrics, timestamp));
            System.out.println(String.format("[HISTOGRAM] Count: %d", metrics.latencyCount));

            System.out.println(String.format("[HISTOGRAM] Completed histogram creation for customer: %s",
                    metrics.customerId));
        } else {
            System.out.println("[HISTOGRAM] Skipping histogram - no latency observations (latencyCount = 0)");
        }
    }

    /**
     * Builds a histogram bucket metric with the 'le' (less than or equal) label.
     * Prometheus histograms require cumulative bucket counts.
     */
    private PrometheusTimeSeries buildHistogramBucket(
            String metricName, double cumulativeCount,
            LatencyMetrics metrics, String le, long timestamp) {

        System.out.println(String.format("[DEBUG] Building histogram bucket: %s, le=%s, value=%.0f",
                metricName, le, cumulativeCount));

        return PrometheusTimeSeries.builder()
                .withMetricName(metricName)
                .addLabel("record_type_indicator", RECORD_TYPE_INDICATOR)
                .addLabel("customerId", nullSafe(metrics.customerId))
                .addLabel("channelType", nullSafe(metrics.channelType))
                .addLabel("le", le)  // Critical: 'le' label defines the bucket upper bound
                .addSample(cumulativeCount, timestamp)
                .build();
    }

    /**
     * Builds a metric without status label (for counters and histogram sum/count).
     */
    private PrometheusTimeSeries buildMetricWithoutStatus(
            String metricName, double value,
            LatencyMetrics metrics, long timestamp) {

        System.out.println(String.format("[DEBUG] Building metric: %s, value: %.2f, timestamp: %d",
                metricName, value, timestamp));

        return PrometheusTimeSeries.builder()
                .withMetricName(metricName)
                .addLabel("record_type_indicator", RECORD_TYPE_INDICATOR)
                .addLabel("customerId", nullSafe(metrics.customerId))
                .addLabel("channelType", nullSafe(metrics.channelType))
                .addSample(value, timestamp)
                .build();
    }

    /**
     * Builds a metric with status label (for status-specific counters).
     */
    private PrometheusTimeSeries buildMetricWithStatus(
            String metricName, double value,
            LatencyMetrics metrics, String status, long timestamp) {

        System.out.println(String.format("[DEBUG] Building metric: %s, value: %.2f, status: %s, timestamp: %d",
                metricName, value, status, timestamp));

        return PrometheusTimeSeries.builder()
                .withMetricName(metricName)
                .addLabel("record_type_indicator", RECORD_TYPE_INDICATOR)
                .addLabel("customerId", nullSafe(metrics.customerId))
                .addLabel("channelType", nullSafe(metrics.channelType))
                .addLabel("status", nullSafe(status))
                .addSample(value, timestamp)
                .build();
    }

    /**
     * Returns "unknown" for null values to ensure valid Prometheus labels.
     */
    private String nullSafe(String value) {
        return value != null ? value : "unknown";
    }
}
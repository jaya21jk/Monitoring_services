package com.syniverse.monitoring.prometheus;

import com.syniverse.monitoring.model.LatencyMetrics;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.Counter;
import io.prometheus.client.Histogram;
import io.prometheus.client.exporter.HTTPServer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Map;

public class PrometheusSink extends RichSinkFunction<LatencyMetrics> {

    private static final Logger LOG = LoggerFactory.getLogger(PrometheusSink.class);

    private final int port;
    private transient HTTPServer server;
    private transient CollectorRegistry registry;

    // Prometheus counter metrics
    private transient Counter messagesTotalCount;
    private transient Counter messagesCountMetrics;

    // Prometheus histogram metric for latency
    private transient Histogram messageLatencyHistogram;

    public PrometheusSink(int port) {
        this.port = port;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        registry = new CollectorRegistry();

        // Total messages count (all statuses combined)
        messagesTotalCount = Counter.build()
                .name("messages_total_count")
                .help("Total messages count")
                .labelNames("record_type_indicator", "customerId", "channelType")
                .register(registry);

        // Messages count by status (SUCCESS/FATAL/RETRYABLE)
        messagesCountMetrics = Counter.build()
                .name("messages_count_metrics")
                .help("Messages count by status")
                .labelNames("record_type_indicator", "customerId", "channelType", "status")
                .register(registry);

        // Histogram for message latency with custom buckets
        messageLatencyHistogram = Histogram.build()
                .name("message_latency_ms")
                .help("Message processing latency in milliseconds")
                .labelNames("record_type_indicator", "customerId", "channelType")
                .buckets(100, 500, 1000, 5000, Double.POSITIVE_INFINITY)  // 0-100, 100-500, 500-1000, 1000-5000, >5000
                .register(registry);

        // ✅ ADD THIS: Force histogram to appear with a dummy observation
//        messageLatencyHistogram.labels("init", "init", "init").observe(0);
//        LOG.info("Histogram initialized with dummy observation");

        try {
            server = new HTTPServer.Builder()
                    .withPort(port)
                    .withRegistry(registry)
                    .build();
//                    (registry, port);
            LOG.info("Prometheus HTTP server started on port {}", port);
        } catch (IOException e) {
            LOG.error("Failed to start Prometheus server on port {}", port, e);
            throw e;
        }
    }

    @Override
    public void invoke(LatencyMetrics metrics, Context context) throws Exception {
        String recordTypeIndicator = metrics.recordTypeIndicator != null ? metrics.recordTypeIndicator : "unknown";
        String customerId = metrics.customerId != null ? metrics.customerId : "unknown";
        String channelType = metrics.channelType != null ? metrics.channelType : "unknown";

        // Update total count (without status dimension)
        messagesTotalCount.labels(recordTypeIndicator, customerId, channelType)
                .inc(metrics.totalMessages);

        // Update count by status (SUCCESS/FATAL/RETRYABLE)
        if (metrics.statusCounts != null && !metrics.statusCounts.isEmpty()) {
            for (Map.Entry<String, Long> entry : metrics.statusCounts.entrySet()) {
                String status = entry.getKey() != null ? entry.getKey() : "unknown";
                long count = entry.getValue();

                messagesCountMetrics.labels(recordTypeIndicator, customerId, channelType, status)
                        .inc(count);
            }
        }

        // Update histogram with latency observations
        if (metrics.latencyCount > 0) {
            // Observe each bucket count
            Histogram.Child latencyChild = messageLatencyHistogram.labels(recordTypeIndicator, customerId, channelType);

            // Observe bucket values (simulate observations based on bucket counts)
            for (long i = 0; i < metrics.bucket_0_100ms; i++) {
                latencyChild.observe(50);  // Representative value for 0-100ms bucket
            }
            for (long i = 0; i < metrics.bucket_100_500ms; i++) {
                latencyChild.observe(300);  // Representative value for 100-500ms bucket
            }
            for (long i = 0; i < metrics.bucket_500_1000ms; i++) {
                latencyChild.observe(750);  // Representative value for 500-1000ms bucket
            }
            for (long i = 0; i < metrics.bucket_1000_5000ms; i++) {
                latencyChild.observe(3000);  // Representative value for 1000-5000ms bucket
            }
            for (long i = 0; i < metrics.bucket_above_5000ms; i++) {
                latencyChild.observe(7500);  // Representative value for >5000ms bucket
            }

            LOG.debug("Updated latency histogram: count={}, sum={}, avg={}",
                    metrics.latencyCount,
                    metrics.latencySum,
                    metrics.latencyCount > 0 ? metrics.latencySum / metrics.latencyCount : 0);
        }

        LOG.debug("Updated Prometheus metrics for recordType: {}, customerId: {}, channelType: {}",
                recordTypeIndicator, customerId, channelType);
    }

    @Override
    public void close() throws Exception {
        if (server != null) {
            server.stop();
            LOG.info("Prometheus HTTP server stopped");
        }
        super.close();
    }
}
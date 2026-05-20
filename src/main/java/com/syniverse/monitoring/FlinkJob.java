package com.syniverse.monitoring;

import com.syniverse.monitoring.aggregation.MessageMetricsAggregateFunction;
import com.syniverse.monitoring.config.FlinkJobConfig;
import com.syniverse.monitoring.model.LatencyMetrics;
import com.syniverse.monitoring.proto.MonitoringRecord;
import com.syniverse.monitoring.serializers.ProtobufDeserializationSchema;
import com.syniverse.monitoring.timeseriesmapper.LatencyMetricsToTimeSeriesMapper;
import org.apache.flink.api.common.ExecutionConfig.ClosureCleanerLevel;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Flink streaming job that consumes monitoring events from Kafka,
 * aggregates latency metrics by customer and channel type,
 * and exports the results to Prometheus.
 */
public class FlinkJob {

    /**
     * Process function that passes aggregated metrics through the window.
     * Used to attach window metadata if needed in future enhancements.
     */
    public static class WindowMetadataProcessFunction
            extends ProcessWindowFunction<LatencyMetrics, LatencyMetrics, String, TimeWindow> {

        @Override
        public void process(String key, Context context,
                            Iterable<LatencyMetrics> elements,
                            Collector<LatencyMetrics> out) {
            // Forward all aggregated metrics from the window
            elements.forEach(out::collect);
        }
    }

    public static void main(String[] args) throws Exception {
        // Load configuration from environment variables
        FlinkJobConfig config = new FlinkJobConfig();

        // Setup Flink environment
        Configuration flinkConfig = new Configuration();
        // Disable closure cleaner to avoid serialization issues with complex objects
        flinkConfig.set(PipelineOptions.CLOSURE_CLEANER_LEVEL, ClosureCleanerLevel.NONE);

        // Enable metrics
        flinkConfig.setString("metrics.reporters", "prom");
        flinkConfig.setString("metrics.reporter.prom.factory.class",
                "org.apache.flink.metrics.prometheus.PrometheusReporterFactory");
        flinkConfig.setString("metrics.reporter.prom.port", "9249");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(flinkConfig);
        env.setParallelism(config.getParallelism());
        // Enable checkpointing every 60 seconds for fault tolerance
        env.enableCheckpointing(60000);

        // Add after environment setup
        EmbeddedRocksDBStateBackend rocksDB = new EmbeddedRocksDBStateBackend(true); // enable incremental checkpoints
        env.setStateBackend(rocksDB);
        env.getCheckpointConfig().setCheckpointStorage("file:///flink-checkpoints");

        // Create Kafka source for consuming monitoring events
        KafkaSource<MonitoringRecord> kafkaSource = KafkaSource.<MonitoringRecord>builder()
                .setBootstrapServers(config.getBootstrapServers())
                .setTopics(config.getInputTopic())
                .setGroupId(config.getGroupId())
                // Start from last committed offset to avoid reprocessing
                .setStartingOffsets(OffsetsInitializer.committedOffsets())
                .setValueOnlyDeserializer(new ProtobufDeserializationSchema())
                // Check for new partitions every 60 seconds
                .setProperty("partition.discovery.interval.ms", "60000")
                .build();

        // Create event stream with watermark strategy for event-time processing
        DataStream<MonitoringRecord> rawEvents = env.fromSource(
                kafkaSource,
                // Allow 5 seconds of out-of-order events
                WatermarkStrategy.<MonitoringRecord>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((event, timestamp) -> {
                            // Extract and normalize timestamp from protobuf
                            long rawTimestamp = event.getEndTimestamp().getSeconds();

                            // Handle different timestamp formats (milliseconds vs seconds)
                            if (rawTimestamp > 1_000_000_000_000L) {
                                // Already in milliseconds
                                return rawTimestamp;
                            } else if (rawTimestamp > 1_000_000_000L) {
                                // Convert seconds to milliseconds
                                return rawTimestamp * 1000;
                            } else {
                                // Invalid timestamp, use current time as fallback
                                System.err.println("[WARN] Unexpected timestamp: " + rawTimestamp);
                                return System.currentTimeMillis();
                            }
                        })
                        // Mark source as idle after 5 seconds of no data to prevent watermark stalling
                        .withIdleness(Duration.ofSeconds(5)),
                "Kafka Protobuf Source"
        ).setParallelism(2);

        // Aggregate metrics by composite key (recordType:customerId:channelType) in 10-second windows
        DataStream<LatencyMetrics> aggregatedMetrics = rawEvents
                // Group by record type, customer, and channel
                .keyBy(record -> record.getRecordTypeIndicator() + ":" +
                        record.getCustomerId() + ":" +
                        record.getChannelType())
                // Create 10-second tumbling windows based on event time
                .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(10)))
                // Allow late events up to 5 seconds after window closes
                .allowedLateness(Duration.ofSeconds(5))
                // Aggregate latency metrics and attach window metadata
                .aggregate(new MessageMetricsAggregateFunction(), new WindowMetadataProcessFunction())
                .name("Message Count Aggregation");

        // Print aggregated metrics to stdout for debugging
//        aggregatedMetrics.print();

        // Setup Prometheus remote write sink
        var prometheusSink = org.apache.flink.connector.prometheus.sink.PrometheusSink.builder()
                .setPrometheusRemoteWriteUrl(config.getPrometheusUrl())
                .setMetricGroupName("flink_message_metrics")
                .build();

        // Transform and send metrics to Prometheus
        aggregatedMetrics
                // Convert LatencyMetrics to Prometheus time series format
                .flatMap(new LatencyMetricsToTimeSeriesMapper())
                .name("LatencyMetrics → PrometheusTimeSeries")
                .setParallelism(config.getParallelism())
                // Log metrics being sent to Prometheus for observability
                .map(ts -> {
                    System.out.println("[PROMETHEUS] Metric: " + ts.getMetricName() +
                            " | labels: " + ts.getLabels() +
                            " | value: " + ts.getSamples());
                    return ts;
                })
                .name("Prometheus Logger")
                .map(ts -> ts).name("Prometheus Record Counter")
//                .disableChaining()
                // Key by metric name and labels for proper batching
                .keyBy(new org.apache.flink.connector.prometheus.sink.PrometheusTimeSeriesLabelsAndMetricNameKeySelector())
                // Write to Prometheus remote write endpoint
                .sinkTo(prometheusSink)
                .name("Prometheus Remote Write");

        // Execute the Flink job
        env.execute("Flink Message Monitoring Job");
    }
}
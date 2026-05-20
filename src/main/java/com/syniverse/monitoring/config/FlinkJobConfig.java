package com.syniverse.monitoring.config;

public class FlinkJobConfig {
    private final String bootstrapServers;
    private final String inputTopic;
    private final String groupId;
    private final String prometheusUrl;
    private final int parallelism;

    public FlinkJobConfig() {
        this.bootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS",
                "b-1.barracudasynintdevsms.z60r9a.c12.kafka.us-east-1.amazonaws.com:9092," +
                        "b-2.barracudasynintdevsms.z60r9a.c12.kafka.us-east-1.amazonaws.com:9092");
        this.inputTopic = System.getenv().getOrDefault("KAFKA_INPUT_TOPIC", "monitoring-events-v1-dev");
        this.groupId = System.getenv().getOrDefault("KAFKA_GROUP_ID", "my-flink-consumer-group");
        this.prometheusUrl = System.getenv().getOrDefault("PROMETHEUS_REMOTE_WRITE_URL",
                "http://prometheus:9090/api/v1/write");
        this.parallelism = Integer.parseInt(System.getenv().getOrDefault("FLINK_PARALLELISM", "2"));
    }

    public String getBootstrapServers() { return bootstrapServers; }
    public String getInputTopic() { return inputTopic; }
    public String getGroupId() { return groupId; }
    public String getPrometheusUrl() { return prometheusUrl; }
    public int getParallelism() { return parallelism; }
}
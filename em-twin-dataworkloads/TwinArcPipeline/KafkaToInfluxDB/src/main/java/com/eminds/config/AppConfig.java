//working final

package com.eminds.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

public class AppConfig implements Serializable {
    private static final Logger LOG = LoggerFactory.getLogger(AppConfig.class);
    private static final long serialVersionUID = 1L;

    // Static configuration properties
    private String inputTopic;
    private String nodeId;
    private String bootstrapServers;
    private String influxUrl;
    private String influxToken;
    private String influxOrg;
    private String influxBucket;
    private String measurement;  // Changed: This is now the actual measurement name
    private String projectId;    // Changed: This will be used as a tag
    private String subAssetId;
    private List<String> sensorColumns = new ArrayList<>();

    // Broadcast configuration properties
    private String broadcastBootstrapServers;
    private String broadcastTopic;

    // Flink job properties
    private int parallelism = 1;
    private long checkpointIntervalMs = 10000;

    public AppConfig() {}

    // Setters for static configuration
    public void setInputTopic(String inputTopic) { this.inputTopic = inputTopic; }
    public void setNodeId(String nodeId) { this.nodeId = nodeId; }
    public void setBootstrapServers(String bootstrapServers) { this.bootstrapServers = bootstrapServers; }
    public void setInfluxUrl(String influxUrl) { this.influxUrl = influxUrl; }
    public void setInfluxToken(String influxToken) { this.influxToken = influxToken; }
    public void setInfluxOrg(String influxOrg) { this.influxOrg = influxOrg; }
    public void setInfluxBucket(String influxBucket) { this.influxBucket = influxBucket; }
    public void setMeasurement(String measurement) { this.measurement = measurement; }  // New
    public void setProjectId(String projectId) { this.projectId = projectId; }
    public void setSubAssetId(String subAssetId) { this.subAssetId = subAssetId; }
    public void setSensorColumns(List<String> sensorColumns) { this.sensorColumns = sensorColumns; }

    // Getters
    public String getInputTopic() { return inputTopic; }
    public String getNodeId() { return nodeId; }
    public String getBootstrapServers() { return bootstrapServers; }
    public String getInfluxUrl() { return influxUrl; }
    public String getInfluxToken() { return influxToken; }
    public String getInfluxOrg() { return influxOrg; }
    public String getInfluxBucket() { return influxBucket; }
    public String getMeasurement() { return measurement; }  // New
    public String getProjectId() { return projectId; }      // Project ID as tag
    public String getSubAssetId() { return subAssetId; }
    public List<String> getSensorColumns() { return new ArrayList<>(sensorColumns); }

    public String getBroadcastBootstrapServers() { return broadcastBootstrapServers; }
    public String getBroadcastTopic() { return broadcastTopic; }
    public int getParallelism() { return parallelism; }
    public long getCheckpointIntervalMs() { return checkpointIntervalMs; }

    // Setters for broadcast and Flink properties
    public void setBroadcastBootstrapServers(String broadcastBootstrapServers) {
        this.broadcastBootstrapServers = broadcastBootstrapServers;
    }
    public void setBroadcastTopic(String broadcastTopic) {
        this.broadcastTopic = broadcastTopic;
    }
    public void setParallelism(int parallelism) { this.parallelism = parallelism; }
    public void setCheckpointIntervalMs(long checkpointIntervalMs) {
        this.checkpointIntervalMs = checkpointIntervalMs;
    }

    public void validateConfig() {
        LOG.info("Validating configuration...");

        if (inputTopic == null || inputTopic.trim().isEmpty()) {
            throw new IllegalArgumentException("Input topic cannot be null or empty");
        }
        if (nodeId == null || nodeId.trim().isEmpty()) {
            throw new IllegalArgumentException("Node ID cannot be null or empty");
        }
        if (bootstrapServers == null || bootstrapServers.trim().isEmpty()) {
            throw new IllegalArgumentException("Bootstrap servers cannot be null or empty");
        }
        if (influxUrl == null || influxUrl.trim().isEmpty()) {
            throw new IllegalArgumentException("InfluxDB URL cannot be null or empty");
        }
        if (influxToken == null || influxToken.trim().isEmpty()) {
            throw new IllegalArgumentException("InfluxDB token cannot be null or empty");
        }
        if (influxOrg == null || influxOrg.trim().isEmpty()) {
            throw new IllegalArgumentException("InfluxDB organization cannot be null or empty");
        }
        if (influxBucket == null || influxBucket.trim().isEmpty()) {
            throw new IllegalArgumentException("InfluxDB bucket cannot be null or empty");
        }
        if (measurement == null || measurement.trim().isEmpty()) {
            throw new IllegalArgumentException("Measurement name cannot be null or empty");
        }
        if (projectId == null || projectId.trim().isEmpty()) {
            throw new IllegalArgumentException("Project ID (Tag) cannot be null or empty");
        }
        if (subAssetId == null || subAssetId.trim().isEmpty()) {
            throw new IllegalArgumentException("SubAsset ID (Tag) cannot be null or empty");
        }
        if (sensorColumns.isEmpty()) {
            throw new IllegalArgumentException("At least one sensor column must be provided");
        }

        if (broadcastBootstrapServers == null || broadcastBootstrapServers.trim().isEmpty()) {
            throw new IllegalArgumentException("Broadcast bootstrap servers cannot be null or empty");
        }
        if (broadcastTopic == null || broadcastTopic.trim().isEmpty()) {
            throw new IllegalArgumentException("Broadcast topic cannot be null or empty");
        }

        LOG.info("Configuration validation passed");
    }

    public void logConfig() {
        LOG.info("=== Application Configuration ===");
        LOG.info("Kafka Configuration:");
        LOG.info("  - Input Topic: {}", inputTopic);
        LOG.info("  - Bootstrap Servers: {}", bootstrapServers);
        LOG.info("");
        LOG.info("Broadcast Configuration:");
        LOG.info("  - Bootstrap Servers: {}", broadcastBootstrapServers);
        LOG.info("  - Topic: {}", broadcastTopic);
        LOG.info("");
        LOG.info("Flink Job Configuration:");
        LOG.info("  - Node ID: {}", nodeId);
        LOG.info("  - Parallelism: {}", parallelism);
        LOG.info("  - Checkpoint Interval: {} ms", checkpointIntervalMs);
        LOG.info("");
        LOG.info("InfluxDB Configuration:");
        LOG.info("  - URL: {}", influxUrl);
        LOG.info("  - Org: {}", influxOrg);
        LOG.info("  - Bucket: {}", influxBucket);
        LOG.info("  - Measurement: {}", measurement);           // Changed
        LOG.info("  - Project ID (Tag): {}", projectId);       // Changed
        LOG.info("  - SubAsset ID (Tag): {}", subAssetId);
        LOG.info("");
        LOG.info("Sensor Configuration:");
        LOG.info("  - Columns: {}", sensorColumns);
        LOG.info("=================================");
    }

    @Override
    public String toString() {
        return "AppConfig{nodeId='" + nodeId + "', inputTopic='" + inputTopic + "'}";
    }
}
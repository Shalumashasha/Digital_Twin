//working final

package com.eminds.config;

import java.util.Arrays;
import java.util.List;
import java.util.ArrayList;
import java.io.Serializable;
import java.util.Map;
import java.util.HashMap;

/**
 * Configuration class for InfluxDB to MinIO data pipeline with broadcast support.
 */
public class FlinkInfluxDBConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    // InfluxDB Configuration
    private String influxUrl;
    private String influxToken;
    private String influxOrg;
    private String influxBucket;
    private String measurementId;
    private String assetId;
    private String subAssetId;
    private String projectId;

    // MinIO Configuration
    private String minioEndpoint;
    private String minioAccessKey;
    private String minioSecretKey;
    private String minioBucket;
    private String minioBasePath;

    // Dynamic Configuration
    private List<String> monitoredFields;
    private int recordThreshold;
    private int slideStep;

    // Flink Configuration
    private int flinkParallelism;
    private long flinkCheckpointInterval;
    private boolean loggingEnabled;
    private boolean debugMode;
    private int broadcastUpdateInterval;

    // Kafka Configuration
    private String kafkaBootstrapServers;
    private String kafkaBroadcastTopic;

    // Logging Configuration
    private String logFilePath;

    public FlinkInfluxDBConfig() {
        // Default constructor
    }

    public FlinkInfluxDBConfig(FlinkInfluxDBConfig other) {
        this.influxUrl = other.influxUrl;
        this.influxToken = other.influxToken;
        this.influxOrg = other.influxOrg;
        this.influxBucket = other.influxBucket;
        this.measurementId = other.measurementId;
        this.assetId = other.assetId;
        this.subAssetId = other.subAssetId;
        this.projectId = other.projectId;
        this.minioEndpoint = other.minioEndpoint;
        this.minioAccessKey = other.minioAccessKey;
        this.minioSecretKey = other.minioSecretKey;
        this.minioBucket = other.minioBucket;
        this.minioBasePath = other.minioBasePath;
        this.monitoredFields = other.monitoredFields != null ? new ArrayList<>(other.monitoredFields) : null;
        this.recordThreshold = other.recordThreshold;
        this.slideStep = other.slideStep;
        this.flinkParallelism = other.flinkParallelism;
        this.flinkCheckpointInterval = other.flinkCheckpointInterval;
        this.loggingEnabled = other.loggingEnabled;
        this.debugMode = other.debugMode;
        this.broadcastUpdateInterval = other.broadcastUpdateInterval;
        this.kafkaBootstrapServers = other.kafkaBootstrapServers;
        this.kafkaBroadcastTopic = other.kafkaBroadcastTopic;
        this.logFilePath = other.logFilePath;
    }

    public void updateFromMap(Map<String, Object> configUpdate) {
        if (configUpdate == null) return;

        // Update Monitored Fields
        Object fieldsObj = configUpdate.get("monitoredFields");
        if (fieldsObj != null) {
            this.monitoredFields = parseMonitoredFields(fieldsObj);
        }

        // Update Thresholds
        if (configUpdate.containsKey("recordThreshold")) {
            this.recordThreshold = parseInteger(configUpdate.get("recordThreshold"), "recordThreshold", this.recordThreshold);
        }
        if (configUpdate.containsKey("slideStep")) {
            this.slideStep = parseInteger(configUpdate.get("slideStep"), "slideStep", this.slideStep);
        }

        // Update IDs
        if (configUpdate.containsKey("measurement.id")) this.measurementId = (String) configUpdate.get("measurement.id");
        if (configUpdate.containsKey("project.id")) this.projectId = (String) configUpdate.get("project.id");
        if (configUpdate.containsKey("asset.id")) this.assetId = (String) configUpdate.get("asset.id");
        if (configUpdate.containsKey("sub.asset.id")) this.subAssetId = (String) configUpdate.get("sub.asset.id");

        // Update MinIO Config
        if (configUpdate.containsKey("minio.endpoint")) this.minioEndpoint = (String) configUpdate.get("minio.endpoint");
        if (configUpdate.containsKey("minio.access.key")) this.minioAccessKey = (String) configUpdate.get("minio.access.key");
        if (configUpdate.containsKey("minio.secret.key")) this.minioSecretKey = (String) configUpdate.get("minio.secret.key");
        if (configUpdate.containsKey("minio.bucket")) this.minioBucket = (String) configUpdate.get("minio.bucket");
        if (configUpdate.containsKey("minio.base.path")) this.minioBasePath = (String) configUpdate.get("minio.base.path");

        // Update InfluxDB Config
        if (configUpdate.containsKey("influx.url")) this.influxUrl = (String) configUpdate.get("influx.url");
        if (configUpdate.containsKey("influx.token")) this.influxToken = (String) configUpdate.get("influx.token");
        if (configUpdate.containsKey("influx.org")) this.influxOrg = (String) configUpdate.get("influx.org");
        if (configUpdate.containsKey("influx.bucket")) this.influxBucket = (String) configUpdate.get("influx.bucket");

        // Update Kafka Config
        if (configUpdate.containsKey("kafka.bootstrap.servers")) this.kafkaBootstrapServers = (String) configUpdate.get("kafka.bootstrap.servers");
        if (configUpdate.containsKey("kafka.broadcast.topic")) this.kafkaBroadcastTopic = (String) configUpdate.get("kafka.broadcast.topic");
    }

    private List<String> parseMonitoredFields(Object obj) {
        List<String> list = new ArrayList<>();
        if (obj instanceof List) {
            for (Object item : (List<?>) obj) {
                if (item != null) list.add(item.toString());
            }
        } else if (obj instanceof String) {
            String[] parts = ((String) obj).split(",");
            for (String p : parts) {
                if (!p.trim().isEmpty()) list.add(p.trim());
            }
        }
        return list;
    }

    private int parseInteger(Object obj, String name, int defaultValue) {
        try {
            if (obj instanceof Number) return ((Number) obj).intValue();
            if (obj instanceof String) return Integer.parseInt((String) obj);
        } catch (Exception e) {
            System.err.println("Failed to parse " + name + ": " + e.getMessage());
        }
        return defaultValue;
    }

    public Map<String, Object> getBroadcastConfig() {
        Map<String, Object> map = new HashMap<>();
        map.put("monitoredFields", new ArrayList<>(monitoredFields));
        map.put("recordThreshold", recordThreshold);
        map.put("slideStep", slideStep);
        map.put("measurement.id", measurementId);
        map.put("project.id", projectId);
        map.put("asset.id", assetId);
        map.put("sub.asset.id", subAssetId);
        map.put("minio.endpoint", minioEndpoint);
        map.put("minio.access.key", minioAccessKey);
        map.put("minio.secret.key", minioSecretKey);
        map.put("minio.bucket", minioBucket);
        map.put("minio.base.path", minioBasePath);
        map.put("influx.url", influxUrl);
        map.put("influx.token", influxToken);
        map.put("influx.org", influxOrg);
        map.put("influx.bucket", influxBucket);
        map.put("kafka.bootstrap.servers", kafkaBootstrapServers);
        map.put("kafka.broadcast.topic", kafkaBroadcastTopic);
        return map;
    }

    // Getters
    public String getInfluxUrl() { return influxUrl; }
    public String getInfluxToken() { return influxToken; }
    public String getInfluxOrg() { return influxOrg; }
    public String getInfluxBucket() { return influxBucket; }
    public String getMeasurementId() { return measurementId; }
    public String getAssetId() { return assetId; }
    public String getSubAssetId() { return subAssetId; }
    public String getProjectId() { return projectId; }

    public String getMinioEndpoint() { return minioEndpoint; }
    public String getMinioAccessKey() { return minioAccessKey; }
    public String getMinioSecretKey() { return minioSecretKey; }
    public String getMinioBucket() { return minioBucket; }
    public String getMinioBasePath() { return minioBasePath; }

    public List<String> getMonitoredFields() {
        return monitoredFields != null ? new ArrayList<>(monitoredFields) : new ArrayList<>();
    }
    public int getRecordThreshold() { return recordThreshold; }
    public int getSlideStep() { return slideStep; }

    public int getFlinkParallelism() { return flinkParallelism; }
    public long getFlinkCheckpointInterval() { return flinkCheckpointInterval; }
    public boolean isLoggingEnabled() { return loggingEnabled; }
    public boolean isDebugMode() { return debugMode; }
    public int getBroadcastUpdateInterval() { return broadcastUpdateInterval; }

    public String getKafkaBootstrapServers() { return kafkaBootstrapServers; }
    public String getKafkaBroadcastTopic() { return kafkaBroadcastTopic; }

    public String getLogFilePath() { return logFilePath; }

    public void validateConfig() {
        if (influxUrl == null || influxUrl.isEmpty()) throw new IllegalArgumentException("InfluxDB URL is required");
        if (influxToken == null || influxToken.isEmpty()) throw new IllegalArgumentException("InfluxDB Token is required");
        if (influxOrg == null || influxOrg.isEmpty()) throw new IllegalArgumentException("InfluxDB Org is required");
        if (influxBucket == null || influxBucket.isEmpty()) throw new IllegalArgumentException("InfluxDB Bucket is required");

        if (minioEndpoint == null || minioEndpoint.isEmpty()) throw new IllegalArgumentException("MinIO Endpoint is required");
        if (minioAccessKey == null || minioAccessKey.isEmpty()) throw new IllegalArgumentException("MinIO Access Key is required");
        if (minioSecretKey == null || minioSecretKey.isEmpty()) throw new IllegalArgumentException("MinIO Secret Key is required");
        if (minioBucket == null || minioBucket.isEmpty()) throw new IllegalArgumentException("MinIO Bucket is required");

        if (monitoredFields == null || monitoredFields.isEmpty()) {
            throw new IllegalArgumentException("At least one monitored field is required");
        }
        if (recordThreshold <= 0) {
            throw new IllegalArgumentException("Record threshold must be positive");
        }
        if (slideStep <= 0) {
            throw new IllegalArgumentException("Slide step must be positive");
        }
    }

    public void logConfig() {
        System.out.println("=== Flink InfluxDB Configuration ===");
        System.out.println("  INFLUXDB:");
        System.out.println("    URL: " + influxUrl);
        System.out.println("    Org: " + influxOrg);
        System.out.println("    Bucket: " + influxBucket);
        System.out.println("    Measurement: " + measurementId);
        System.out.println("    Asset ID: " + assetId);
        System.out.println("    Sub Asset ID: " + subAssetId);
        System.out.println("    Project ID: " + projectId);
        System.out.println("  POLLING:");
        System.out.println("    Record Threshold: " + recordThreshold);
        System.out.println("    Slide Step: " + slideStep);
        System.out.println("  MINIO:");
        System.out.println("    Endpoint: " + minioEndpoint);
        System.out.println("    Bucket: " + minioBucket);
        System.out.println("    Base Path: " + minioBasePath);
        System.out.println("  FLINK:");
        System.out.println("    Parallelism: " + flinkParallelism);
        System.out.println("    Checkpoint Interval: " + flinkCheckpointInterval + "ms");
        System.out.println("    Logging Enabled: " + loggingEnabled);
        System.out.println("    Debug Mode: " + debugMode);
        System.out.println("  BROADCAST:");
        System.out.println("    Update Interval: " + broadcastUpdateInterval + " minutes");
        System.out.println("    Kafka Servers: " + kafkaBootstrapServers);
        System.out.println("    Kafka Topic: " + kafkaBroadcastTopic);
        System.out.println("  LOGGING:");
        System.out.println("    Log File Path: " + logFilePath);
        System.out.println("  MONITORED FIELDS (" + monitoredFields.size() + "):");
        for (int i = 0; i < monitoredFields.size(); i++) {
            System.out.println("    " + (i + 1) + ". " + monitoredFields.get(i));
        }
        System.out.println("===================================");
    }

    public static class Builder {
        private FlinkInfluxDBConfig config;

        public Builder() {
            config = new FlinkInfluxDBConfig();
        }

        public Builder influxUrl(String influxUrl) {
            config.influxUrl = influxUrl;
            return this;
        }

        public Builder influxToken(String influxToken) {
            config.influxToken = influxToken;
            return this;
        }

        public Builder influxOrg(String influxOrg) {
            config.influxOrg = influxOrg;
            return this;
        }

        public Builder influxBucket(String influxBucket) {
            config.influxBucket = influxBucket;
            return this;
        }

        public Builder measurementId(String measurementId) {
            config.measurementId = measurementId;
            return this;
        }

        public Builder assetId(String assetId) {
            config.assetId = assetId;
            return this;
        }

        public Builder subAssetId(String subAssetId) {
            config.subAssetId = subAssetId;
            return this;
        }

        public Builder projectId(String projectId) {
            config.projectId = projectId;
            return this;
        }

        public Builder minioEndpoint(String minioEndpoint) {
            config.minioEndpoint = minioEndpoint;
            return this;
        }

        public Builder minioAccessKey(String minioAccessKey) {
            config.minioAccessKey = minioAccessKey;
            return this;
        }

        public Builder minioSecretKey(String minioSecretKey) {
            config.minioSecretKey = minioSecretKey;
            return this;
        }

        public Builder minioBucket(String minioBucket) {
            config.minioBucket = minioBucket;
            return this;
        }

        public Builder minioBasePath(String minioBasePath) {
            config.minioBasePath = minioBasePath;
            return this;
        }

        public Builder monitoredFields(List<String> monitoredFields) {
            config.monitoredFields = new ArrayList<>(monitoredFields);
            return this;
        }

        public Builder monitoredFields(String... monitoredFields) {
            config.monitoredFields = Arrays.asList(monitoredFields);
            return this;
        }

        public Builder recordThreshold(int recordThreshold) {
            config.recordThreshold = recordThreshold;
            return this;
        }

        public Builder slideStep(int slideStep) {
            config.slideStep = slideStep;
            return this;
        }

        public Builder flinkParallelism(int flinkParallelism) {
            config.flinkParallelism = flinkParallelism;
            return this;
        }

        public Builder flinkCheckpointInterval(long flinkCheckpointInterval) {
            config.flinkCheckpointInterval = flinkCheckpointInterval;
            return this;
        }

        public Builder loggingEnabled(boolean loggingEnabled) {
            config.loggingEnabled = loggingEnabled;
            return this;
        }

        public Builder debugMode(boolean debugMode) {
            config.debugMode = debugMode;
            return this;
        }

        public Builder broadcastUpdateInterval(int broadcastUpdateInterval) {
            config.broadcastUpdateInterval = broadcastUpdateInterval;
            return this;
        }

        public Builder kafkaBootstrapServers(String kafkaBootstrapServers) {
            config.kafkaBootstrapServers = kafkaBootstrapServers;
            return this;
        }

        public Builder kafkaBroadcastTopic(String kafkaBroadcastTopic) {
            config.kafkaBroadcastTopic = kafkaBroadcastTopic;
            return this;
        }

        public Builder logFilePath(String logFilePath) {
            config.logFilePath = logFilePath;
            return this;
        }

        public FlinkInfluxDBConfig build() {
            return config;
        }
    }
}


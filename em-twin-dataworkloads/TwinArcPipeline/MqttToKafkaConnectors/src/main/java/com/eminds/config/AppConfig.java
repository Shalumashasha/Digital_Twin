//working final

package com.eminds.config;

import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileInputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.*;
import java.util.stream.Collectors;

public class AppConfig {
    private static final Logger LOG = LoggerFactory.getLogger(AppConfig.class);

    // Connection properties
    private final String mqttUrl;
    private final String kafkaUrl;
    private final String kafkaAcks;
    private final boolean kafkaIdempotence;

    // Job properties
    private final String mqttTopic;
    private final String kafkaTopic;
    private final String assetId;
    private final List<String> sensorNames;

    // Processing properties
    private final long checkpointInterval;
    private final long deduplicationWindowMs;
    private final String checkpointPath;
    private final String logBaseDir;

    // MQTT Client Configuration
    private final String mqttClientId;
    private final int mqttQos;
    private final boolean mqttCleanSession;
    private final int mqttConnectionTimeout;
    private final int mqttKeepAliveInterval;
    private final int mqttMaxInflight;
    private final String mqttPersistenceDir;

    // Kafka Advanced Configuration
    private final int kafkaRetries;
    private final int kafkaBatchSize;
    private final int kafkaLingerMs;
    private final long kafkaBufferMemory;
    private final String kafkaCompressionType;
    private final int kafkaMaxInFlightRequests;
    private final long kafkaTransactionTimeout;
    private final String kafkaAutoOffsetReset;

    // Flink Advanced Configuration
    private final int flinkMaxConcurrentCheckpoints;
    private final int flinkTolerableCheckpointFailures;
    private final int flinkRestartAttempts;
    private final long flinkRestartDelay;
    private final long flinkCheckpointMinPause;
    private final long flinkCheckpointTimeout;

    // Broadcast Configuration Properties
    private final String broadcastConfigKafkaUrl;
    private final String broadcastConfigKafkaTopic;

    // InfluxDB Configuration Properties
    private final String influxDbUrl;
    private final String influxDbToken;
    private final String influxDbOrg;
    private final String influxDbBucket;
    private final String influxDbMeasurement;
    private final String influxDbProjectId;

    // Partition configuration - NOW BASED ON SENSOR COUNT
    private final int numPartitions;

    public AppConfig(ParameterTool params) throws Exception {
        LOG.info("=== INITIALIZING APP CONFIG ===");
        LOG.info("Current working directory: {}", System.getProperty("user.dir"));

        // Load static and dynamic configuration
        ParameterTool staticParams = loadStaticProperties();
        ParameterTool dynamicParams = loadDynamicProperties(params);

        // Merge: dynamic config overrides static
        ParameterTool finalParams = staticParams.mergeWith(dynamicParams);

        // Get paths from configuration
        this.checkpointPath = finalParams.get("checkpoint.path", "file:///tmp/flink-checkpoints");
        this.logBaseDir = finalParams.get("log.base.dir", "./logs");

        LOG.info("=== FINAL ASSIGNED PATHS ===");
        LOG.info("Assigned checkpointPath: {}", this.checkpointPath);
        LOG.info("Assigned logBaseDir: {}", this.logBaseDir);

        // Set log directory system property and fix logging
        setLoggingSystemProperty(this.logBaseDir);

        // Validate required properties
        validateRequiredProperties(finalParams);

        // Create directories
        this.mqttPersistenceDir = getMqttPersistenceDir(this.checkpointPath);
        createDirectories();

        // Load Connection Configs
        this.mqttUrl = finalParams.get("mqtt.url");
        this.kafkaUrl = finalParams.get("kafka.url");
        this.kafkaAcks = finalParams.get("kafka.acks");
        this.kafkaIdempotence = finalParams.getBoolean("kafka.enable.idempotence");

        // Load Job Configs
        this.mqttTopic = finalParams.get("mqtt.topic");
        this.kafkaTopic = finalParams.get("kafka.topic");
        this.assetId = finalParams.get("asset.id");
        this.sensorNames = parseSensorConfig(finalParams.get("sensor.config"));

        // CRITICAL: Calculate partitions based on EXACT sensor count
        this.numPartitions = calculatePartitionsFromSensors(this.sensorNames);

        // Processing Configs
        this.checkpointInterval = finalParams.getLong("checkpoint.interval");
        this.deduplicationWindowMs = finalParams.getLong("deduplication.window.ms");

        // MQTT Client Configuration
        this.mqttClientId = generatePersistentMqttClientId(finalParams.get("mqtt.clientId"), assetId);
        this.mqttQos = finalParams.getInt("mqtt.qos");
        this.mqttCleanSession = finalParams.getBoolean("mqtt.cleanSession");
        this.mqttConnectionTimeout = finalParams.getInt("mqtt.connectionTimeout");
        this.mqttKeepAliveInterval = finalParams.getInt("mqtt.keepAliveInterval");
        this.mqttMaxInflight = finalParams.getInt("mqtt.max.inflight");

        // Kafka Advanced Configuration
        this.kafkaRetries = finalParams.getInt("kafka.retries");
        this.kafkaBatchSize = finalParams.getInt("kafka.batch.size");
        this.kafkaLingerMs = finalParams.getInt("kafka.linger.ms");
        this.kafkaBufferMemory = finalParams.getLong("kafka.buffer.memory");
        this.kafkaCompressionType = finalParams.get("kafka.compression.type");
        this.kafkaMaxInFlightRequests = finalParams.getInt("kafka.max.in.flight.requests");
        this.kafkaTransactionTimeout = finalParams.getLong("kafka.transaction.timeout");
        this.kafkaAutoOffsetReset = finalParams.get("kafka.auto.offset.reset", "latest");

        // Flink Advanced Configuration
        this.flinkMaxConcurrentCheckpoints = finalParams.getInt("flink.max.concurrent.checkpoints");
        this.flinkTolerableCheckpointFailures = finalParams.getInt("flink.tolerable.checkpoint.failures");
        this.flinkRestartAttempts = finalParams.getInt("flink.restart.attempts");
        this.flinkRestartDelay = finalParams.getLong("flink.restart.delay");
        this.flinkCheckpointMinPause = finalParams.getLong("flink.checkpoint.min.pause");
        this.flinkCheckpointTimeout = finalParams.getLong("flink.checkpoint.timeout");

        // Broadcast Configuration Properties
        this.broadcastConfigKafkaUrl = finalParams.get("broadcastconfig.kafka.url", this.kafkaUrl);
        this.broadcastConfigKafkaTopic = finalParams.get("broadcastconfig.kafka.topic", "emnewConfig");

        // InfluxDB Configuration
        this.influxDbUrl = finalParams.get("influxdb.url");
        this.influxDbToken = finalParams.get("influxdb.token");
        this.influxDbOrg = finalParams.get("influxdb.org");
        this.influxDbBucket = finalParams.get("influxdb.bucket");
        this.influxDbMeasurement = finalParams.get("influxdb.measurement", finalParams.get("influxdb.project.id")); // Default
                                                                                                                    // to
                                                                                                                    // project
                                                                                                                    // id
                                                                                                                    // if
                                                                                                                    // measurement
                                                                                                                    // not
                                                                                                                    // set
        this.influxDbProjectId = finalParams.get("influxdb.project.id");

        logConfiguration();
    }

    /**
     * CRITICAL: Calculate partitions based on EXACT sensor count
     * Each sensor gets its own partition for proper ordering
     */
    private int calculatePartitionsFromSensors(List<String> sensors) {
        if (sensors == null || sensors.isEmpty()) {
            LOG.warn("No sensors configured. Using 1 partition as default.");
            return 1;
        }

        int sensorCount = sensors.size();

        // Direct mapping: number of sensors = number of partitions
        LOG.info("=== PARTITION CALCULATION ===");
        LOG.info("Sensor count: {}", sensorCount);
        LOG.info("Partitions to create: {} (1:1 mapping)", sensorCount);
        LOG.info("Sensors:");
        for (int i = 0; i < sensors.size(); i++) {
            LOG.info("  [Partition {}] -> {}", i, sensors.get(i));
        }

        return sensorCount;
    }

    private ParameterTool loadStaticProperties() throws Exception {
        try {
            LOG.info("Loading static properties from classpath (application.properties)...");
            ParameterTool staticParams = ParameterTool.fromPropertiesFile(
                    getClass().getClassLoader().getResourceAsStream("application.properties"));
            LOG.info("Static properties loaded successfully");
            return staticParams;
        } catch (Exception e) {
            LOG.error("Could not load static properties from classpath", e);
            throw new RuntimeException("application.properties not found in classpath", e);
        }
    }

    private ParameterTool loadDynamicProperties(ParameterTool params) throws Exception {
        String configFile = params.get("config.file");

        if (configFile == null || configFile.isEmpty()) {
            LOG.warn("No config.file specified via command line arguments. Using default configuration only.");
            return ParameterTool.fromMap(new HashMap<>());
        }

        File config = new File(configFile);
        LOG.info("Looking for config file at: {}", config.getAbsolutePath());

        if (config.exists() && config.canRead()) {
            LOG.info("SUCCESS: Loading dynamic configuration from: {}", config.getAbsolutePath());
            try (FileInputStream fis = new FileInputStream(config)) {
                Properties props = new Properties();
                props.load(fis);

                LOG.info("=== DYNAMIC CONFIG CONTENTS ===");
                props.forEach((key, value) -> {
                    LOG.info("DYNAMIC CONFIG - {} = {}", key, value);
                });

                return ParameterTool.fromMap(props.entrySet().stream()
                        .collect(Collectors.toMap(
                                e -> e.getKey().toString(),
                                e -> e.getValue().toString())));
            }
        } else {
            LOG.error("FAILED: Config file not found or cannot be read: {}", config.getAbsolutePath());
            return ParameterTool.fromMap(new HashMap<>());
        }
    }

    private void setLoggingSystemProperty(String logBaseDir) {
        try {
            Path logPath = Paths.get(logBaseDir).toAbsolutePath().normalize();
            if (!Files.exists(logPath)) {
                Files.createDirectories(logPath);
            }

            String logFilePath = logPath.resolve("application.log").toString();
            System.setProperty("log.base.dir", logBaseDir);
            System.setProperty("log.file.path", logFilePath);
            System.setProperty("log4j.appender.file.File", logFilePath);

            LOG.info("Log file path set to: {}", logFilePath);
        } catch (Exception e) {
            LOG.warn("Failed to set log file path, using default location", e);
        }
    }

    private String generatePersistentMqttClientId(String baseClientId, String assetId) {
        if (baseClientId == null || baseClientId.isEmpty()) {
            baseClientId = "flink-mqtt-producer";
        }

        String cleanAssetId = assetId.replaceAll("[^a-zA-Z0-9_-]", "_");
        String cleanBaseId = baseClientId
                .replaceAll("tcp://", "")
                .replaceAll("tcp:", "")
                .replaceAll("[/\\\\:]", "-")
                .replaceAll("\\s+", "-");

        return cleanBaseId + "-" + cleanAssetId + "-persistent";
    }

    private String getMqttPersistenceDir(String checkpointPath) {
        try {
            LOG.info("Parsing MQTT persistence directory from checkpoint path: {}", checkpointPath);

            String localPath;
            if (checkpointPath.startsWith("file://")) {
                try {
                    URI uri = new URI(checkpointPath);
                    localPath = Paths.get(uri).toString();
                } catch (Exception e) {
                    localPath = checkpointPath.substring(7);
                    if (System.getProperty("os.name").toLowerCase().contains("win")) {
                        if (localPath.matches("^/[A-Za-z]:.*")) {
                            localPath = localPath.substring(1);
                        }
                    }
                }
            } else {
                localPath = checkpointPath;
            }

            Path persistencePath = Paths.get(localPath, "mqtt-persistence");
            String result = persistencePath.toAbsolutePath().normalize().toString();
            LOG.info("MQTT persistence directory: {}", result);

            return result;

        } catch (Exception e) {
            LOG.warn("Failed to create MQTT persistence directory path, using default", e);
            return "./mqtt-persistence";
        }
    }

    private void createDirectories() {
        try {
            LOG.info("=== CREATING DIRECTORIES ===");

            Path logPath = Paths.get(logBaseDir).toAbsolutePath().normalize();
            if (!Files.exists(logPath)) {
                Files.createDirectories(logPath);
                LOG.info("Created log directory: {}", logPath);
            }

            if (checkpointPath.startsWith("file://")) {
                String localPath;
                try {
                    URI uri = new URI(checkpointPath);
                    localPath = Paths.get(uri).toString();
                } catch (Exception e) {
                    localPath = checkpointPath.substring(7);
                    if (System.getProperty("os.name").toLowerCase().contains("win")) {
                        if (localPath.matches("^/[A-Za-z]:.*")) {
                            localPath = localPath.substring(1);
                        }
                    }
                }

                Path checkpointDir = Paths.get(localPath).toAbsolutePath().normalize();
                if (!Files.exists(checkpointDir)) {
                    Files.createDirectories(checkpointDir);
                    LOG.info("Created checkpoint directory: {}", checkpointDir);
                }
            }

            Path mqttPersistencePath = Paths.get(mqttPersistenceDir);
            if (!Files.exists(mqttPersistencePath)) {
                Files.createDirectories(mqttPersistencePath);
                LOG.info("Created MQTT persistence directory: {}", mqttPersistencePath);
            }

        } catch (Exception e) {
            LOG.error("Failed to create directories", e);
            throw new RuntimeException("Directory creation failed", e);
        }
    }

    private void validateRequiredProperties(ParameterTool params) {
        String[] required = {
                "mqtt.url", "kafka.url", "mqtt.topic", "asset.id",
                "broadcastconfig.kafka.url", "broadcastconfig.kafka.topic"
        };

        List<String> missing = new ArrayList<>();
        for (String key : required) {
            if (!params.has(key)) {
                missing.add(key);
            }
        }

        if (!missing.isEmpty()) {
            String errorMsg = "Missing required properties: " + missing;
            LOG.error(errorMsg);
            throw new IllegalArgumentException(errorMsg);
        }
    }

    private List<String> parseSensorConfig(String sensorConfigStr) {
        if (sensorConfigStr == null || sensorConfigStr.trim().isEmpty()) {
            LOG.info("No sensor configuration in properties. Will use broadcast configuration.");
            return new ArrayList<>();
        }
        return Arrays.stream(sensorConfigStr.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toList());
    }

    private void logConfiguration() {
        LOG.info("=== MQTT → Kafka Configuration ===");
        LOG.info("MQTT URL: {}", mqttUrl);
        LOG.info("MQTT Topic: {}", mqttTopic);
        LOG.info("Kafka URL: {}", kafkaUrl);
        LOG.info("Kafka Topic: {}", kafkaTopic);
        LOG.info("Asset ID: {}", assetId);
        LOG.info("Configured Sensors: {}", sensorNames.size());
        LOG.info("Partitions: {} (1 partition per sensor)", numPartitions);
        LOG.info("Checkpoint Path: {}", checkpointPath);
        LOG.info("=== BROADCAST CONFIGURATION ===");
        LOG.info("Broadcast Kafka URL: {}", broadcastConfigKafkaUrl);
        LOG.info("Broadcast Topic: {}", broadcastConfigKafkaTopic);
        LOG.info("=== INFLUXDB CONFIGURATION ===");
        LOG.info("InfluxDB URL: {}", influxDbUrl);
        LOG.info("InfluxDB Org: {}", influxDbOrg);
        LOG.info("InfluxDB Bucket: {}", influxDbBucket);
        LOG.info("InfluxDB Project ID: {}", influxDbProjectId);
        LOG.info("InfluxDB Measurement: {}", influxDbMeasurement);
        LOG.info("===================================");
    }

    // Getters
    public String getMqttUrl() {
        return mqttUrl;
    }

    public String getKafkaUrl() {
        return kafkaUrl;
    }

    public String getKafkaAcks() {
        return kafkaAcks;
    }

    public boolean getKafkaIdempotence() {
        return kafkaIdempotence;
    }

    public String getMqttTopic() {
        return mqttTopic;
    }

    public String getKafkaTopic() {
        return kafkaTopic;
    }

    public String getAssetId() {
        return assetId;
    }

    public List<String> getSensorNames() {
        return sensorNames;
    }

    public long getCheckpointInterval() {
        return checkpointInterval;
    }

    public long getDeduplicationWindowMs() {
        return deduplicationWindowMs;
    }

    public String getCheckpointPath() {
        return checkpointPath;
    }

    public String getLogBaseDir() {
        return logBaseDir;
    }

    public String getMqttPersistenceDir() {
        return mqttPersistenceDir;
    }

    public String getMqttClientId() {
        return mqttClientId;
    }

    public int getMqttQos() {
        return mqttQos;
    }

    public boolean isMqttCleanSession() {
        return mqttCleanSession;
    }

    public int getMqttConnectionTimeout() {
        return mqttConnectionTimeout;
    }

    public int getMqttKeepAliveInterval() {
        return mqttKeepAliveInterval;
    }

    public int getMqttMaxInflight() {
        return mqttMaxInflight;
    }

    public int getKafkaRetries() {
        return kafkaRetries;
    }

    public int getKafkaBatchSize() {
        return kafkaBatchSize;
    }

    public int getKafkaLingerMs() {
        return kafkaLingerMs;
    }

    public long getKafkaBufferMemory() {
        return kafkaBufferMemory;
    }

    public String getKafkaCompressionType() {
        return kafkaCompressionType;
    }

    public int getKafkaMaxInFlightRequests() {
        return kafkaMaxInFlightRequests;
    }

    public long getKafkaTransactionTimeout() {
        return kafkaTransactionTimeout;
    }

    public int getFlinkMaxConcurrentCheckpoints() {
        return flinkMaxConcurrentCheckpoints;
    }

    public int getFlinkTolerableCheckpointFailures() {
        return flinkTolerableCheckpointFailures;
    }

    public int getFlinkRestartAttempts() {
        return flinkRestartAttempts;
    }

    public long getFlinkRestartDelay() {
        return flinkRestartDelay;
    }

    public long getFlinkCheckpointMinPause() {
        return flinkCheckpointMinPause;
    }

    public long getFlinkCheckpointTimeout() {
        return flinkCheckpointTimeout;
    }

    public String getBroadcastConfigKafkaUrl() {
        return broadcastConfigKafkaUrl;
    }

    public String getBroadcastConfigKafkaTopic() {
        return broadcastConfigKafkaTopic;
    }

    public int getNumPartitions() {
        return numPartitions;
    }

    public String getInfluxDbUrl() {
        return influxDbUrl;
    }

    public String getInfluxDbToken() {
        return influxDbToken;
    }

    public String getInfluxDbOrg() {
        return influxDbOrg;
    }

    public String getInfluxDbBucket() {
        return influxDbBucket;
    }

    public String getInfluxDbMeasurement() {
        return influxDbMeasurement;
    }

    public String getInfluxDbProjectId() {
        return influxDbProjectId;
    }
}
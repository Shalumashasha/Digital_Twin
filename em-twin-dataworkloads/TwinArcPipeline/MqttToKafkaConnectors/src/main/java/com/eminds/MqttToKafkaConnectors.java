//working final

package com.eminds;

import com.eminds.config.AppConfig;
import com.eminds.config.OutputConfig;
import com.eminds.data.AssetRecord;
import com.eminds.processors.DeduplicationFunction;
import com.eminds.processors.OutputConfigBroadcastProcessFunction;
import com.eminds.sinks.BroadcastProcessFunctionForSink;
import com.eminds.sinks.BroadcastProcessFunctionForInfluxDBSink;
import com.eminds.sources.MqttSensorSource;
import com.eminds.sources.OutputConfigSource;
import com.eminds.utils.KafkaUtils;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.runtime.state.filesystem.FsStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.log4j.PropertyConfigurator;
import org.apache.log4j.LogManager;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class MqttToKafkaConnectors {
    // IMPORTANT: Logger moved to main() to control initialization timing
    private static final String CONFIG_FILE_NAME = "application.properties";

    public static void main(String[] args) {
        // CRITICAL: Set log.base.dir BEFORE creating logger to avoid log4j
        // initialization error
        preConfigureLogging(args);

        // NOW safe to create logger - log4j will use the system property we just set
        final Logger LOG = LoggerFactory.getLogger(MqttToKafkaConnectors.class);

        LOG.info("Starting MQTT to Kafka Flink application with DYNAMIC PARTITIONING...");

        try {
            // Parse command line arguments
            ParameterTool commandLineParams = parseCommandLineArgs(LOG, args);

            // Load configurations
            ParameterTool propertiesParams = loadStaticProperties(LOG);
            ParameterTool finalParams = propertiesParams.mergeWith(commandLineParams);

            AppConfig config = new AppConfig(finalParams);

            // Setup Flink environment
            StreamExecutionEnvironment env = setupFlinkEnvironment(config, finalParams);

            LOG.info("=== CONFIGURATION ===");
            LOG.info("MQTT URL: {}", config.getMqttUrl());
            LOG.info("MQTT Topic: {}", config.getMqttTopic());
            LOG.info("Asset ID: {}", config.getAssetId());
            LOG.info("Initial Kafka URL: {}", config.getKafkaUrl());
            LOG.info("Initial Kafka Topic: {}", config.getKafkaTopic());
            LOG.info("Initial Sensors: {}", config.getSensorNames().size());
            LOG.info("Kafka Topic Partitions: {} (1:1 with sensor count)", config.getNumPartitions());
            LOG.info("Broadcast Kafka: {}", config.getBroadcastConfigKafkaUrl());
            LOG.info("Broadcast Topic: {}", config.getBroadcastConfigKafkaTopic());

            // SET MINIMAL PARALLELISM (1-4 tasks only)
            // Partition count ≠ Parallelism
            // We'll have few parallel tasks, but each can handle multiple partitions
            int parallelism = 2; // Minimal parallelism for reliability
            env.setParallelism(parallelism);
            LOG.info("Parallelism: {} (minimal for processing)", parallelism);
            LOG.info("NOTE: Kafka topic will have {} partitions (matching sensor count)",
                    config.getNumPartitions());

            // ========== SETUP BROADCAST CONFIGURATION STREAM ==========
            String broadcastKafkaUrl = config.getBroadcastConfigKafkaUrl();
            String broadcastTopic = config.getBroadcastConfigKafkaTopic();
            String broadcastGroupId = "flink-output-config-consumer-" + config.getAssetId();

            LOG.info("Setting up broadcast configuration stream...");
            LOG.info("Broadcast Kafka: {}:{}", broadcastKafkaUrl, broadcastTopic);

            // Create output configuration stream
            DataStream<String> outputConfigStream = env.addSource(
                    OutputConfigSource.createOutputConfigConsumer(
                            broadcastKafkaUrl, broadcastTopic, broadcastGroupId))
                    .name("Output Configuration Source")
                    .uid("output-config-source")
                    .setParallelism(1);

            // Parse output configuration JSON to OutputConfig objects
            DataStream<OutputConfig> parsedOutputConfigStream = outputConfigStream
                    .map(json -> {
                        try {
                            return OutputConfigSource.parseOutputConfig(json);
                        } catch (Exception e) {
                            LOG.error("Failed to parse output config JSON: {}", json, e);
                            return null;
                        }
                    })
                    .filter(cfg -> cfg != null && cfg.getAssetId() != null)
                    .name("Parse Output Configuration")
                    .uid("parse-output-configuration")
                    .setParallelism(1);

            // Create broadcast stream for output configs
            BroadcastStream<OutputConfig> broadcastOutputConfigStream = parsedOutputConfigStream
                    .broadcast(OutputConfigBroadcastProcessFunction.OUTPUT_CONFIG_DESCRIPTOR);

            // ========== SETUP MQTT SOURCE ==========
            LOG.info("Setting up MQTT source for asset: {}", config.getAssetId());
            DataStream<AssetRecord> sourceStream = env.addSource(
                    new MqttSensorSource(
                            config.getMqttUrl(),
                            config.getMqttTopic(),
                            config.getAssetId(),
                            config.getSensorNames(),
                            config.getMqttClientId(),
                            config.getMqttQos(),
                            config.isMqttCleanSession(),
                            config.getMqttConnectionTimeout(),
                            config.getMqttKeepAliveInterval(),
                            config.getMqttMaxInflight(),
                            config.getMqttPersistenceDir()))
                    .name("MQTT Source - " + config.getAssetId())
                    .uid("mqtt-source-" + config.getAssetId())
                    .setParallelism(1);

            // ========== CONNECT WITH OUTPUT CONFIG BROADCAST ==========
            LOG.info("Setting up output configuration processor...");
            SingleOutputStreamOperator<AssetRecord> filteredStream = sourceStream
                    .connect(broadcastOutputConfigStream)
                    .process(new OutputConfigBroadcastProcessFunction(
                            config.getAssetId(),
                            config.getKafkaUrl(),
                            config.getKafkaTopic(),
                            config.getSensorNames(),
                            config.getNumPartitions()))
                    .name("Output Configuration Processor")
                    .uid("output-config-processor")
                    .setParallelism(parallelism);

            // ========== APPLY DEDUPLICATION ==========
            LOG.info("Setting up deduplication...");
            SingleOutputStreamOperator<AssetRecord> dedupedStream = filteredStream
                    .keyBy(record -> record.sensor_type)
                    .process(new DeduplicationFunction(config.getDeduplicationWindowMs()))
                    .name("Deduplication - " + config.getAssetId())
                    .uid("deduplication-" + config.getAssetId())
                    .setParallelism(parallelism);

            // ========== CREATE DYNAMIC KAFKA SINK WITH 1:1 PARTITION MAPPING ==========
            LOG.info("Setting up dynamic Kafka sink with 1:1 partition mapping...");
            dedupedStream
                    .keyBy(record -> record.sensor_type)
                    .connect(broadcastOutputConfigStream)
                    .process(new BroadcastProcessFunctionForSink(
                            config.getAssetId(),
                            config.getKafkaUrl(),
                            config.getKafkaTopic(),
                            config.getKafkaAcks(),
                            config.getKafkaIdempotence(),
                            config.getKafkaRetries(),
                            config.getKafkaBatchSize(),
                            config.getKafkaLingerMs(),
                            config.getKafkaBufferMemory(),
                            config.getKafkaCompressionType(),
                            config.getKafkaMaxInFlightRequests(),
                            config.getKafkaTransactionTimeout(),
                            config.getSensorNames()))
                    .name("Kafka Sink with Partition Mapping")
                    .uid("kafka-sink-partitioned")
                    .setParallelism(parallelism);

            // Add console sink for debugging
            dedupedStream.print()
                    .name("Console Sink")
                    .uid("console-sink")
                    .setParallelism(1);

            // ========== SETUP INFLUXDB SINK ==========
            LOG.info("Setting up InfluxDB sink...");
            dedupedStream
                    .connect(broadcastOutputConfigStream)
                    .process(new BroadcastProcessFunctionForInfluxDBSink(
                            config.getAssetId(),
                            config.getInfluxDbUrl(),
                            config.getInfluxDbToken(),
                            config.getInfluxDbOrg(),
                            config.getInfluxDbBucket(),
                            config.getInfluxDbMeasurement(),
                            config.getInfluxDbProjectId()))
                    .name("InfluxDB Sink")
                    .uid("influxdb-sink")
                    .setParallelism(parallelism);

            LOG.info("==============================================");
            LOG.info("STARTING MQTT TO KAFKA PIPELINE");
            LOG.info("==============================================");
            LOG.info("MQTT: {} -> {}", config.getMqttUrl(), config.getMqttTopic());
            LOG.info("Kafka: {} -> {}", config.getKafkaUrl(), config.getKafkaTopic());
            LOG.info("Sensors: {} (1 sensor = 1 partition)", config.getSensorNames().size());
            LOG.info("Topic Partitions: {} (matches sensor count)", config.getNumPartitions());
            LOG.info("Processing Parallelism: {} (minimal)", parallelism);
            LOG.info("Broadcast Updates: {} -> {}", broadcastKafkaUrl, broadcastTopic);
            LOG.info("==============================================");

            // Execute the Flink job
            env.execute("MQTT to Kafka with Dynamic Partitioning - " + config.getAssetId());

        } catch (Exception e) {
            LOG.error("Fatal error in Flink job execution", e);
            System.exit(1);
        } finally {
            // Cleanup AdminClients
            try {
                KafkaUtils.shutdown();
            } catch (Exception e) {
                LOG.warn("Error during cleanup", e);
            }
        }
    }

    private static ParameterTool parseCommandLineArgs(Logger LOG, String[] args) throws Exception {
        LOG.info("Command line arguments count: {}", args.length);
        for (int i = 0; i < args.length; i++) {
            LOG.info("Argument {}: {}", i, args[i]);
        }

        try {
            ParameterTool commandLineParams = ParameterTool.fromArgs(args);
            LOG.info("Successfully parsed command line arguments");
            return commandLineParams;
        } catch (Exception e) {
            LOG.error("Failed to parse command line arguments: {}", e.getMessage());
            LOG.info("Expected format: --config.file /path/to/config.properties");
            LOG.info("But received: {}", String.join(" ", args));

            if (args.length == 1 && !args[0].startsWith("--")) {
                LOG.info("Detected direct file path, converting to proper argument format");
                String[] newArgs = { "--config.file", args[0] };
                return ParameterTool.fromArgs(newArgs);
            } else {
                throw e;
            }
        }
    }

    /**
     * Pre-configure logging BEFORE any logger is created.
     * This prevents log4j initialization errors when trying to create file
     * appenders.
     */
    private static void preConfigureLogging(String[] args) {
        try {
            System.out.println("[PRE-LOG] Starting pre-configuration...");

            // Try to load config file to get log.base.dir
            String configFile = extractConfigFilePath(args);
            System.out.println("[PRE-LOG] Config file: " + configFile);
            String logBaseDir = "./logs"; // Default

            if (configFile != null && !configFile.isEmpty()) {
                File config = new File(configFile);
                System.out.println("[PRE-LOG] File exists: " + config.exists() + ", readable: " + config.canRead());
                if (config.exists() && config.canRead()) {
                    try (FileInputStream fis = new FileInputStream(config)) {
                        Properties props = new Properties();
                        props.load(fis);
                        logBaseDir = props.getProperty("log.base.dir", logBaseDir);
                        System.out.println("[PRE-LOG] Loaded from config: " + logBaseDir);
                    }
                }
            }

            // Set system property BEFORE log4j initializes
            Path logPath = Paths.get(logBaseDir).toAbsolutePath().normalize();
            if (!Files.exists(logPath)) {
                Files.createDirectories(logPath);
            }
            System.setProperty("log.base.dir", logBaseDir);
            System.out.println("[PRE-LOG] Set system property: log.base.dir = " + System.getProperty("log.base.dir"));

            // Force log4j to reconfigure with the new system property
            reconfigureLog4j();
            System.out.println("[PRE-LOG] Log4j reconfigured successfully");

        } catch (Exception e) {
            System.err.println("[PRE-LOG] ERROR: " + e.getMessage());
            e.printStackTrace();
            // Silent fail - use default
            System.setProperty("log.base.dir", "./logs");
        }
    }

    /**
     * Extract config file path from command line args
     */
    private static String extractConfigFilePath(String[] args) {
        for (int i = 0; i < args.length - 1; i++) {
            if ("--config.file".equals(args[i])) {
                return args[i + 1];
            }
        }
        // Check if single arg without --config.file prefix
        if (args.length == 1 && !args[0].startsWith("--")) {
            return args[0];
        }
        return null;
    }

    /**
     * Reconfigure log4j to pick up the system property we just set
     */
    private static void reconfigureLog4j() {
        try {
            // Reset log4j configuration
            LogManager.resetConfiguration();
            // Reload configuration - this will now use the system property we set
            PropertyConfigurator.configure(
                    MqttToKafkaConnectors.class.getClassLoader().getResource("log4j.properties"));
        } catch (Exception e) {
            System.err.println("[PRE-LOG] Failed to reconfigure log4j: " + e.getMessage());
        }
    }

    private static ParameterTool loadStaticProperties(Logger LOG) throws IOException {
        try {
            LOG.info("Loading static properties from classpath (application.properties)...");
            ParameterTool staticParams = ParameterTool.fromPropertiesFile(
                    MqttToKafkaConnectors.class.getClassLoader().getResourceAsStream(CONFIG_FILE_NAME));
            LOG.info("Static properties loaded successfully");
            return staticParams;
        } catch (IOException e) {
            LOG.error("Could not load static properties file: {}.", CONFIG_FILE_NAME, e);
            return ParameterTool.fromMap(new java.util.HashMap<>());
        }
    }

    private static StreamExecutionEnvironment setupFlinkEnvironment(AppConfig config, ParameterTool finalParams) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().setGlobalJobParameters(finalParams);

        // Configure Flink checkpointing and restart strategies
        env.enableCheckpointing(config.getCheckpointInterval());
        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        checkpointConfig.setMinPauseBetweenCheckpoints(config.getFlinkCheckpointMinPause());
        checkpointConfig.setCheckpointTimeout(config.getFlinkCheckpointTimeout());
        checkpointConfig.setMaxConcurrentCheckpoints(config.getFlinkMaxConcurrentCheckpoints());
        checkpointConfig.setTolerableCheckpointFailureNumber(config.getFlinkTolerableCheckpointFailures());
        checkpointConfig.setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // Set state backend with the configured checkpoint path
        // EXPLICITLY set checkpoint storage to the configured path (supports file://
        // and s3://)
        env.getCheckpointConfig().setCheckpointStorage(config.getCheckpointPath());

        // Using cluster default state backend instead (like other jobs)
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                config.getFlinkRestartAttempts(),
                Time.of(config.getFlinkRestartDelay(), TimeUnit.MILLISECONDS)));

        return env;
    }
}
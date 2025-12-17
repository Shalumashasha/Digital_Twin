//working final

package com.eminds.config;

import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileInputStream;
import java.util.*;

public class FlinkParameterToolConfigSource implements ConfigurationSource {
    private static final Logger LOG = LoggerFactory.getLogger(FlinkParameterToolConfigSource.class);
    private static final String STATIC_CONFIG_FILE = "application.properties";

    @Override
    public FlinkInfluxDBConfig loadConfig(String[] args) throws IllegalArgumentException {
        LOG.info("Loading configuration with {} arguments", args.length);
        for (int i = 0; i < args.length; i++) {
            LOG.info("Argument {}: {}", i, args[i]);
        }

        // Load static configuration first
        ParameterTool staticParams = loadStaticProperties();

        // Handle different argument formats
        ParameterTool commandLineParams = parseCommandLineArgs(args);

        // Load external config file if specified
        ParameterTool fileParams = loadExternalConfigFile(commandLineParams);

        // Merge configurations
        ParameterTool finalParams = staticParams.mergeWith(commandLineParams).mergeWith(fileParams);

        LOG.info("=== CONFIGURATION MERGE DEBUG ===");
        LOG.info("Static config - influx.url: {}", staticParams.get("influx.url", "NOT_FOUND"));
        LOG.info("Command line - influx.url: {}", commandLineParams.get("influx.url", "NOT_FOUND"));
        LOG.info("File config - influx.url: {}", fileParams.get("influx.url", "NOT_FOUND"));
        LOG.info("Final config - influx.url: {}", finalParams.get("influx.url"));

        FlinkInfluxDBConfig.Builder builder = new FlinkInfluxDBConfig.Builder();

        // Load required configuration
        builder.influxUrl(finalParams.get("influx.url"))
                .influxToken(finalParams.get("influx.token"))
                .influxOrg(finalParams.get("influx.org"))
                .influxBucket(finalParams.get("influx.bucket"))
                .measurementId(finalParams.get("measurement.id"))
                .projectId(finalParams.get("project.id"))
                .assetId(finalParams.get("asset.id"))
                .subAssetId(finalParams.get("sub.asset.id"))
                .minioEndpoint(finalParams.get("minio.endpoint"))
                .minioAccessKey(finalParams.get("minio.access.key"))
                .minioSecretKey(finalParams.get("minio.secret.key"))
                .minioBucket(finalParams.get("minio.bucket"))
                .minioBasePath(finalParams.get("minio.base.path"))
                .kafkaBootstrapServers(finalParams.get("kafka.bootstrap.servers"))
                .kafkaBroadcastTopic(finalParams.get("kafka.broadcast.topic"))
                .logFilePath(finalParams.get("log.file.path")); // Added log file path

        String sensorString = finalParams.get("monitored.fields");
        builder.monitoredFields(parseSensorFields(sensorString));

        // Load polling configuration
        builder.recordThreshold(finalParams.getInt("record.threshold", 10))
                .slideStep(finalParams.getInt("slide.step", 1));

        // Load static Flink configuration
        builder.flinkParallelism(finalParams.getInt("flink.parallelism", 1))
                .flinkCheckpointInterval(finalParams.getLong("flink.checkpoint.interval", 10000))
                .loggingEnabled(finalParams.getBoolean("logging.enabled", true))
                .debugMode(finalParams.getBoolean("debug.mode", false))
                .broadcastUpdateInterval(finalParams.getInt("broadcast.update.interval", 5));

        FlinkInfluxDBConfig config = builder.build();
        config.validateConfig();
        config.logConfig();

        return config;
    }

    private ParameterTool parseCommandLineArgs(String[] args) {
        if (args.length == 0) {
            LOG.info("No command line arguments provided");
            return ParameterTool.fromMap(new HashMap<>());
        }

        // Handle single file path argument
        if (args.length == 1 && !args[0].startsWith("--")) {
            LOG.info("Detected single file path argument: {}", args[0]);
            Map<String, String> params = new HashMap<>();
            params.put("config.file", args[0]);
            return ParameterTool.fromMap(params);
        }

        // Handle traditional --key value format
        return ParameterTool.fromArgs(args);
    }

    private ParameterTool loadStaticProperties() {
        try {
            LOG.info("Loading static properties from classpath: {}", STATIC_CONFIG_FILE);
            ParameterTool staticParams = ParameterTool.fromPropertiesFile(
                    getClass().getClassLoader().getResourceAsStream(STATIC_CONFIG_FILE));
            LOG.info("Static properties loaded successfully");
            return staticParams;
        } catch (Exception e) {
            LOG.warn("Could not load static properties from classpath, using defaults", e);
            return ParameterTool.fromMap(new HashMap<>());
        }
    }

    private ParameterTool loadExternalConfigFile(ParameterTool params) {
        String configFile = params.get("config.file");

        if (configFile == null || configFile.isEmpty()) {
            LOG.info("No config.file specified, using command line/static config only");
            return ParameterTool.fromMap(new HashMap<>());
        }

        File config = new File(configFile);
        LOG.info("Looking for config file at: {}", config.getAbsolutePath());
        LOG.info("Config file exists: {}", config.exists());
        LOG.info("Config file can read: {}", config.canRead());

        if (config.exists() && config.canRead()) {
            LOG.info("SUCCESS: Loading external configuration from: {}", config.getAbsolutePath());
            try (FileInputStream fis = new FileInputStream(config)) {
                Properties props = new Properties();
                props.load(fis);

                LOG.info("=== EXTERNAL CONFIG CONTENTS ===");
                props.forEach((key, value) -> LOG.info("EXTERNAL CONFIG - {} = {}", key, value));
                LOG.info("=== END EXTERNAL CONFIG ===");

                return ParameterTool.fromMap(props.entrySet().stream()
                        .collect(java.util.stream.Collectors.toMap(
                                e -> e.getKey().toString(),
                                e -> e.getValue().toString()
                        )));
            } catch (Exception e) {
                LOG.error("Failed to load external config file: {}", config.getAbsolutePath(), e);
                return ParameterTool.fromMap(new HashMap<>());
            }
        } else {
            LOG.error("FAILED: Config file not found or cannot be read: {}", config.getAbsolutePath());
            return ParameterTool.fromMap(new HashMap<>());
        }
    }

    private List<String> parseSensorFields(String sensorString) {
        if (sensorString == null || sensorString.trim().isEmpty()) {
            throw new IllegalArgumentException("monitored.fields cannot be null or empty");
        }

        String cleaned = sensorString.replace("\"", "").replace("'", "").trim();
        String[] parts = cleaned.split(",");
        List<String> fields = new ArrayList<>();
        for (String part : parts) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                fields.add(trimmed);
            }
        }

        if (fields.isEmpty()) {
            throw new IllegalArgumentException("No valid monitored fields found in: " + sensorString);
        }

        return fields;
    }
}

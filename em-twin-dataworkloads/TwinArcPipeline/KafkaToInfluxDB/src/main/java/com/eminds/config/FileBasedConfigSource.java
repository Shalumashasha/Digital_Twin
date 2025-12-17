//working final

package com.eminds.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

public class FileBasedConfigSource implements ConfigurationSource {
    private static final Logger LOG = LoggerFactory.getLogger(FileBasedConfigSource.class);

    @Override
    public AppConfig loadConfig(String[] args) throws IllegalArgumentException {
        String configFilePath = extractConfigFilePath(args);
        LOG.info("Loading configuration from file: {}", configFilePath);

        Properties props = new Properties();
        try (InputStream input = new FileInputStream(configFilePath)) {
            props.load(input);
            LOG.info("Successfully loaded {} properties from config file", props.size());
        } catch (IOException e) {
            LOG.error("Failed to load configuration file: {}", configFilePath, e);
            throw new IllegalArgumentException("Failed to load configuration file: " + configFilePath, e);
        }

        return createConfigFromProperties(props);
    }

    private String extractConfigFilePath(String[] args) {
        if (args.length == 0) {
            throw new IllegalArgumentException("Configuration file path must be provided as argument");
        }

        if (args[0].equals("--config.file") || args[0].equals("-config.file")) {
            if (args.length < 2) {
                throw new IllegalArgumentException("Missing file path after --config.file flag");
            }
            return args[1];
        }

        if (args[0].equals("--config-file") || args[0].equals("-config-file")) {
            if (args.length < 2) {
                throw new IllegalArgumentException("Missing file path after --config-file flag");
            }
            return args[1];
        }

        return args[0];
    }

    private AppConfig createConfigFromProperties(Properties props) {
        AppConfig config = new AppConfig();

        // Load Kafka configuration
        config.setInputTopic(getProperty(props, "kafka.input.topic"));
        config.setBootstrapServers(getProperty(props, "kafka.bootstrap.servers"));

        // Load Flink job configuration
        config.setNodeId(getProperty(props, "flink.node.id"));

        // Load InfluxDB configuration
        config.setInfluxUrl(getProperty(props, "influxdb.url"));
        config.setInfluxToken(getProperty(props, "influxdb.token"));
        config.setInfluxOrg(getProperty(props, "influxdb.org"));
        config.setInfluxBucket(getProperty(props, "influxdb.bucket"));
        config.setMeasurement(getProperty(props, "influxdb.measurement"));    // This should read influxdb.measurement
        config.setProjectId(getProperty(props, "influxdb.project.id"));       // This should read influxdb.project.id
        config.setSubAssetId(getProperty(props, "influxdb.sub.asset.id"));

        // Load sensor columns
        String sensorColumns = getProperty(props, "sensor.columns");
        config.setSensorColumns(parseSensorColumns(sensorColumns));

        // Load broadcast configuration
        String broadcastBootstrap = getProperty(props, "broadcastconfig.kafka.bootstrap.servers");
        String broadcastTopic = getProperty(props, "broadcastconfig.kafka.topic");
        config.setBroadcastBootstrapServers(broadcastBootstrap);
        config.setBroadcastTopic(broadcastTopic);

        // Log loaded configuration
        LOG.info("=== File-Based Configuration ===");
        LOG.info("Kafka - Input Topic: {}", config.getInputTopic());
        LOG.info("Kafka - Bootstrap: {}", config.getBootstrapServers());
        LOG.info("Broadcast - Bootstrap: {}", config.getBroadcastBootstrapServers());
        LOG.info("Broadcast - Topic: {}", config.getBroadcastTopic());
        LOG.info("Flink - Node ID: {}", config.getNodeId());
        LOG.info("InfluxDB - URL: {}", config.getInfluxUrl());
        LOG.info("InfluxDB - Org: {}", config.getInfluxOrg());
        LOG.info("InfluxDB - Bucket: {}", config.getInfluxBucket());
        LOG.info("InfluxDB - Measurement: {}", config.getMeasurement());
        LOG.info("InfluxDB - Project ID (Tag): {}", config.getProjectId());
        LOG.info("InfluxDB - SubAsset: {}", config.getSubAssetId());
        LOG.info("Sensor Columns: {}", config.getSensorColumns());
        LOG.info("=================================");

        config.validateConfig();
        return config;
    }

    private String getProperty(Properties props, String key) {
        String value = props.getProperty(key);
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException("Required property '" + key + "' is missing or empty");
        }
        return value.trim();
    }

    private List<String> parseSensorColumns(String sensorString) {
        List<String> columns = new ArrayList<>();
        if (sensorString != null && !sensorString.trim().isEmpty()) {
            String[] parts = sensorString.split(",");
            for (String part : parts) {
                String trimmed = part.trim();
                if (!trimmed.isEmpty()) {
                    columns.add(trimmed);
                }
            }
        }
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("At least one sensor column must be specified");
        }
        return columns;
    }
}
//working final

package com.eminds.config;

import org.apache.flink.api.java.utils.ParameterTool;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.util.Properties;

public class AppConfig implements Serializable {

    private static final String DEFAULT_CONFIG_FILE = "application.properties";
    private final Properties properties;

    private AppConfig(Properties properties) {
        this.properties = properties;
    }

    public static AppConfig load(ParameterTool params) throws IOException {
        Properties props = new Properties();

        // 1. Load from classpath (defaults)
        try (InputStream input = AppConfig.class.getClassLoader().getResourceAsStream(DEFAULT_CONFIG_FILE)) {
            if (input != null) {
                props.load(input);
            } else {
                System.out.println("Warning: Default " + DEFAULT_CONFIG_FILE + " not found in classpath.");
            }
        }

        // 2. Load from external file if provided via --config
        String externalConfigPath = params.get("config");
        if (externalConfigPath != null) {
            System.out.println("Loading external configuration from: " + externalConfigPath);
            try (FileInputStream input = new FileInputStream(externalConfigPath)) {
                props.load(input);
            }
        }

        return new AppConfig(props);
    }

    public String getKafkaBrokers() {
        return properties.getProperty("kafka.brokers", "localhost:9092");
    }

    public String getSensorTopic() {
        String topic = properties.getProperty("kafka.topic.sensor");
        if (topic == null) {
            topic = properties.getProperty("kafka.topic");
        }
        return topic != null ? topic : "sensor-data";
    }

    public String getConfigTopic() {
        return properties.getProperty("kafka.topic.config", "model-config");
    }

    public String getConsumerGroup() {
        String group = properties.getProperty("kafka.consumer.group");
        if (group == null) {
            group = properties.getProperty("kafka.group.id");
        }
        return group != null ? group : "flink-sensor-consumer";
    }

    public String getCheckpointDir() {
        return properties.getProperty("flink.checkpoint.dir", "file:///tmp/checkpoints");
    }

    public String getProjectId() {
        return properties.getProperty("project.id", "default_project");
    }

    public String getAssetId() {
        return properties.getProperty("asset.id", "default_asset");
    }

    public String getModelConfigPath() {
        return properties.getProperty("model.config.path");
    }

    public String getLogFile() {
        return properties.getProperty("logging.output.file", "logs/job.log");
    }

    public String getInfluxDbUrl() {
        return properties.getProperty("influxdb.url");
    }

    public String getInfluxDbToken() {
        return properties.getProperty("influxdb.token");
    }

    public String getInfluxDbOrg() {
        return properties.getProperty("influxdb.org");
    }

    public String getInfluxDbBucket() {
        return properties.getProperty("influxdb.bucket");
    }

    public Properties getProperties() {
        return properties;
    }
}

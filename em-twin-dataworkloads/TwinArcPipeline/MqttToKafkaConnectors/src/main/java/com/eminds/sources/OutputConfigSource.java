//working final

package com.eminds.sources;

import com.eminds.config.OutputConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Properties;
import java.util.Map;
import java.util.Arrays;

public class OutputConfigSource {
    private static final Logger LOG = LoggerFactory.getLogger(OutputConfigSource.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    /**
     * Creates a Kafka consumer for output configuration updates with default
     * "latest" offset reset
     */
    public static FlinkKafkaConsumer<String> createOutputConfigConsumer(
            String bootstrapServers,
            String configTopic,
            String groupId) {
        return createOutputConfigConsumer(bootstrapServers, configTopic, groupId, "latest");
    }

    /**
     * Creates a Kafka consumer for output configuration updates
     */
    public static FlinkKafkaConsumer<String> createOutputConfigConsumer(
            String bootstrapServers,
            String configTopic,
            String groupId,
            String autoOffsetReset) {

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, autoOffsetReset);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

        return new FlinkKafkaConsumer<>(configTopic, new SimpleStringSchema(), props);
    }

    /**
     * Parses output configuration JSON into OutputConfig object
     */
    public static OutputConfig parseOutputConfig(String jsonConfig) throws Exception {
        try {
            // Parse JSON to map first
            Map<String, Object> configMap = mapper.readValue(jsonConfig, Map.class);

            OutputConfig config = new OutputConfig();

            // Extract configurations with multiple possible field names
            config.setAssetId(getStringValue(configMap, "assetId", "asset.id", "asset_id"));
            config.setKafkaUrl(getStringValue(configMap, "kafkaUrl", "kafka.url", "outputKafkaUrl"));
            config.setKafkaTopic(getStringValue(configMap, "kafkaTopic", "kafka.topic", "outputKafkaTopic"));

            // Parse InfluxDB fields
            config.setInfluxDbUrl(getStringValue(configMap, "influxdb.url", "influxDbUrl", "influxdbUrl", "influxUrl"));
            config.setInfluxDbToken(
                    getStringValue(configMap, "influxdb.token", "influxDbToken", "influxdbToken", "influxToken"));
            config.setInfluxDbOrg(getStringValue(configMap, "influxdb.org", "influxDbOrg", "influxdbOrg", "influxOrg"));
            config.setInfluxDbBucket(
                    getStringValue(configMap, "influxdb.bucket", "influxDbBucket", "influxdbBucket", "influxBucket"));
            config.setInfluxDbMeasurement(getStringValue(configMap, "influxdb.measurement", "influxDbMeasurement",
                    "influxdbMeasurement", "measurement"));
            config.setInfluxDbProjectId(
                    getStringValue(configMap, "influxdb.project.id", "project.id", "projectId", "influxDbProjectId"));

            // Parse sensor names
            Object sensorObj = configMap.get("sensorNames");
            if (sensorObj == null)
                sensorObj = configMap.get("sensor.config");
            if (sensorObj == null)
                sensorObj = configMap.get("sensorConfig");

            if (sensorObj instanceof String) {
                String sensorConfig = (String) sensorObj;
                if (!sensorConfig.isEmpty()) {
                    List<String> sensorNames = Arrays.asList(sensorConfig.split("\\s*,\\s*"));
                    config.setSensorNames(sensorNames);
                }
            } else if (sensorObj instanceof List) {
                config.setSensorNames((List<String>) sensorObj);
            }

            config.setAdvancedConfig(configMap);

            LOG.info("Parsed output config for asset: {}", config.getAssetId());
            LOG.info("Kafka: {}:{}", config.getKafkaUrl(), config.getKafkaTopic());
            LOG.info("Sensors: {}", config.getSensorNames() != null ? config.getSensorNames().size() : 0);

            return config;

        } catch (Exception e) {
            LOG.error("Failed to parse output configuration JSON: {}", jsonConfig, e);
            throw e;
        }
    }

    private static String getStringValue(Map<String, Object> map, String... keys) {
        for (String key : keys) {
            if (map.containsKey(key)) {
                Object value = map.get(key);
                if (value instanceof String) {
                    return (String) value;
                }
            }
        }
        return "";
    }
}
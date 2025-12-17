//working final

package com.eminds.config;

import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.type.TypeReference;
import org.apache.flink.api.common.functions.MapFunction;

/**
 * Handles dynamic configuration updates via broadcast stream
 */
public class BroadcastConfigSource {
    private static final Logger LOG = LoggerFactory.getLogger(BroadcastConfigSource.class);

    // Broadcast state descriptor for dynamic configurations
    public static final MapStateDescriptor<String, Object> BROADCAST_CONFIG_DESCRIPTOR =
            new MapStateDescriptor<>(
                    "broadcastConfig",
                    Types.STRING,
                    Types.GENERIC(Object.class)
            );

    /**
     * Create a broadcast stream from configuration updates
     */
    public static BroadcastStream<Map<String, Object>> createBroadcastStream(
            StreamExecutionEnvironment env,
            FlinkInfluxDBConfig initialConfig) {

        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", initialConfig.getKafkaBootstrapServers());
        properties.setProperty("group.id", "flink-broadcast-config-group");

        FlinkKafkaConsumer<String> consumer = new FlinkKafkaConsumer<>(
                initialConfig.getKafkaBroadcastTopic(),
                new SimpleStringSchema(),
                properties
        );

        // Read from Kafka and parse JSON
        DataStream<Map<String, Object>> configUpdates = env
                .addSource(consumer)
                .name("Kafka Config Source")
                .map(new MapFunction<String, Map<String, Object>>() {
                    private final ObjectMapper mapper = new ObjectMapper();

                    @Override
                    public Map<String, Object> map(String value) throws Exception {
                        try {
                            return mapper.readValue(value, new TypeReference<Map<String, Object>>() {});
                        } catch (Exception e) {
                            LOG.error("Failed to parse config update: {}", value, e);
                            return new HashMap<>(); // Return empty map on error
                        }
                    }
                })
                .filter(map -> !map.isEmpty()) // Filter out failed parses
                .name("Config Parser");

        return configUpdates
                .broadcast(BROADCAST_CONFIG_DESCRIPTOR);
    }


    /**
     * Process function that handles broadcast configuration updates
     */
    public static class BroadcastConfigProcessor
            extends BroadcastProcessFunction<String, Map<String, Object>, String> {

        private FlinkInfluxDBConfig config;
        private transient Logger log;

        public BroadcastConfigProcessor(FlinkInfluxDBConfig config) {
            // Create a deep copy and ensure it's not null
            if (config == null) {
                throw new IllegalArgumentException("Config cannot be null for BroadcastConfigProcessor");
            }
            this.config = new FlinkInfluxDBConfig(config); // Create a copy
        }

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
            log = LoggerFactory.getLogger(BroadcastConfigProcessor.class);

            // Check if config is initialized
            if (config == null) {
                log.error("Config is null in open() method! Creating default config.");
                // Create a minimal default config
                config = new FlinkInfluxDBConfig.Builder()
                        .monitoredFields("date_time", "turbine_id")
                        .influxUrl("http://localhost:8086")
                        .influxToken("token")
                        .influxOrg("org")
                        .influxBucket("bucket")
                        .measurementId("measurement")
                        .assetId("asset")
                        .subAssetId("subAsset")
                        .projectId("default_project_id")
                        .minioEndpoint("http://localhost:9000")
                        .minioAccessKey("accessKey")
                        .minioSecretKey("secretKey")
                        .minioBucket("bucket")
                        .minioBasePath("path")
                        .build();
            }

            log.info("Broadcast Config Processor initialized");
            log.info("   Initial config - Fields: {}",
                    config.getMonitoredFields().size());
        }

        @Override
        public void processElement(
                String data,
                ReadOnlyContext ctx,
                Collector<String> out) throws Exception {

            // Check if data is null
            if (data == null || data.trim().isEmpty()) {
                log.warn("Received null or empty data element, skipping...");
                return;
            }

            // Check if config is available
            if (config == null) {
                log.error("Config is null in processElement, cannot process data");

                // Try to get config from broadcast state as fallback
                try {
                    ReadOnlyBroadcastState<String, Object> broadcastState =
                            ctx.getBroadcastState(BROADCAST_CONFIG_DESCRIPTOR);

                    if (broadcastState != null) {
                        // Use immutableEntries() to read from broadcast state
                        Iterable<Map.Entry<String, Object>> entries = broadcastState.immutableEntries();
                        if (entries != null) {
                            Map<String, Object> configMap = new HashMap<>();
                            for (Map.Entry<String, Object> entry : entries) {
                                configMap.put(entry.getKey(), entry.getValue());
                            }

                            if (!configMap.isEmpty()) {
                                updateLocalConfig(configMap);
                                log.info("Successfully reloaded config from broadcast state");
                            } else {
                                log.info("Broadcast state is empty, using default config");
                            }
                        }
                    }
                } catch (Exception e) {
                    log.error("Failed to reload config from broadcast state: {}", e.getMessage());
                    // Still pass through data even without config
                }
            }

            // Pass through the data
            out.collect(data);
        }

        @Override
        public void processBroadcastElement(
                Map<String, Object> configUpdate,
                Context ctx,
                Collector<String> out) throws Exception {

            log.info("Received configuration update in processor:");

            // Check if configUpdate is null
            if (configUpdate == null) {
                log.error("Received null config update, skipping...");
                return;
            }

            // Log all keys for debugging
            log.info("Config update keys: {}", configUpdate.keySet());
            log.info("Config update values: {}", configUpdate);

            // Update broadcast state
            BroadcastState<String, Object> broadcastState =
                    ctx.getBroadcastState(BROADCAST_CONFIG_DESCRIPTOR);

            if (broadcastState == null) {
                log.error("Broadcast state is null!");
                return;
            }

            // Clear old state and add new configuration
            broadcastState.clear();
            for (Map.Entry<String, Object> entry : configUpdate.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    broadcastState.put(entry.getKey(), entry.getValue());
                }
            }

            // Update local config directly from the incoming map
            updateLocalConfig(configUpdate);

            log.info("Configuration updated in processor successfully");

            // Add null check before logging config details
            if (config != null) {
                log.info("   Current config - Fields: {}, Threshold: {}, Slide: {}",
                        config.getMonitoredFields().size(),
                        config.getRecordThreshold(),
                        config.getSlideStep());
            } else {
                log.error("   Local config is null after update!");
            }
        }

        private void updateLocalConfig(Map<String, Object> configUpdate) {
            try {
                log.info("Processing configuration update...");

                // Get global config or local fallback
                FlinkInfluxDBConfig current = ConfigState.getConfig();
                if (current == null) {
                    if (config != null) {
                        current = config;
                        ConfigState.setConfig(current);
                    } else {
                        log.error("No configuration available to update!");
                        return;
                    }
                }

                // Apply updates
                current.updateFromMap(configUpdate);

                // Update local reference
                this.config = current;

                log.info("Configuration updated successfully.");
                log.info("   - Fields: {}", current.getMonitoredFields().size());
                log.info("   - Threshold: {}", current.getRecordThreshold());
                log.info("   - MinIO Path: {}", current.getMinioBasePath());

            } catch (Exception e) {
                log.error("Error updating config: {}", e.getMessage(), e);
            }
        }

        public FlinkInfluxDBConfig getCurrentConfig() {
            return config;
        }
    }
}


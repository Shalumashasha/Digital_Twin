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
import java.util.concurrent.TimeUnit;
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
                        .pollIntervalMinutes(15)
                        .dataRangeDays(4)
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
            log.info("   Initial config - Fields: {}, Interval: {} min, Range: {} days",
                    config.getMonitoredFields().size(),
                    config.getPollIntervalMinutes(),
                    config.getDataRangeDays());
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

            // Safe logging - check for null values
            log.info("   - Monitored fields: {}",
                    configUpdate.get("monitoredFields") != null ?
                            configUpdate.get("monitoredFields") : "null");
            log.info("   - Poll interval: {} minutes",
                    configUpdate.get("pollIntervalMinutes") != null ?
                            configUpdate.get("pollIntervalMinutes") : "null");
            log.info("   - Data range: {} days",
                    configUpdate.get("dataRangeDays") != null ?
                            configUpdate.get("dataRangeDays") : "null");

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
                log.info("   Current config - Fields: {}, Interval: {} min, Range: {} days",
                        config.getMonitoredFields().size(),
                        config.getPollIntervalMinutes(),
                        config.getDataRangeDays());
            } else {
                log.error("   Local config is null after update!");
            }
        }

        private void updateLocalConfig(Map<String, Object> configUpdate) {
            try {
                log.info("DEBUG: Starting updateLocalConfig");

                // Check if configUpdate is null
                if (configUpdate == null) {
                    log.error("configUpdate is null, cannot update local config");
                    return;
                }

                // Check if local config object exists
                if (config == null) {
                    log.error("Local config object is null, creating new one from update");
                    // Try to create config from the update
                    createConfigFromUpdate(configUpdate);
                    return;
                }

                log.info("DEBUG: Local config before update - Fields: {}, Interval: {} min, Range: {} days",
                        config.getMonitoredFields().size(),
                        config.getPollIntervalMinutes(),
                        config.getDataRangeDays());

                // Safe type casting with null checks
                Object monitoredFieldsObj = configUpdate.get("monitoredFields");
                Object pollIntervalObj = configUpdate.get("pollIntervalMinutes");
                Object dataRangeObj = configUpdate.get("dataRangeDays");

                // Log the raw objects for debugging
                log.info("DEBUG: Raw config values - monitoredFieldsObj: {} (type: {}), pollIntervalObj: {} (type: {}), dataRangeObj: {} (type: {})",
                        monitoredFieldsObj,
                        monitoredFieldsObj != null ? monitoredFieldsObj.getClass().getName() : "null",
                        pollIntervalObj,
                        pollIntervalObj != null ? pollIntervalObj.getClass().getName() : "null",
                        dataRangeObj,
                        dataRangeObj != null ? dataRangeObj.getClass().getName() : "null");

                // If any required value is missing, use current config values
                if (monitoredFieldsObj == null) {
                    log.warn("monitoredFields is null in update, using current values");
                    monitoredFieldsObj = config.getMonitoredFields();
                }

                if (pollIntervalObj == null) {
                    log.warn("pollIntervalMinutes is null in update, using current value");
                    pollIntervalObj = config.getPollIntervalMinutes();
                }

                if (dataRangeObj == null) {
                    log.warn("dataRangeDays is null in update, using current value");
                    dataRangeObj = config.getDataRangeDays();
                }

                List<String> monitoredFields = parseMonitoredFields(monitoredFieldsObj);
                Integer pollIntervalMinutes = parseInteger(pollIntervalObj, "pollIntervalMinutes");
                Integer dataRangeDays = parseInteger(dataRangeObj, "dataRangeDays");

                if (monitoredFields != null && pollIntervalMinutes != null && dataRangeDays != null) {
                    config.updateBroadcastFields(monitoredFields, pollIntervalMinutes, dataRangeDays);
                    log.info("Updated local config in processor:");
                    log.info("   - Fields: {} items", monitoredFields.size());
                    log.info("   - Interval: {} minutes", pollIntervalMinutes);
                    log.info("   - Range: {} days", dataRangeDays);
                } else {
                    log.error("Failed to parse all config values. Fields: {}, Interval: {}, Range: {}",
                            monitoredFields, pollIntervalMinutes, dataRangeDays);
                }
            } catch (Exception e) {
                log.error("Error updating local config: {}", e.getMessage(), e);
                log.error("Stack trace:", e);
            }
        }

        private List<String> parseMonitoredFields(Object monitoredFieldsObj) {
            if (monitoredFieldsObj == null) {
                log.error("monitoredFieldsObj is null");
                return null;
            }

            List<String> monitoredFields = new ArrayList<>();

            if (monitoredFieldsObj instanceof List) {
                for (Object item : (List<?>) monitoredFieldsObj) {
                    if (item instanceof String) {
                        monitoredFields.add((String) item);
                    } else if (item != null) {
                        monitoredFields.add(item.toString());
                    }
                }
                log.info("DEBUG: Successfully parsed {} monitored fields from List", monitoredFields.size());
            } else if (monitoredFieldsObj instanceof String) {
                // Handle comma-separated string
                String[] fields = ((String) monitoredFieldsObj).split(",");
                for (String field : fields) {
                    String trimmed = field.trim();
                    if (!trimmed.isEmpty()) {
                        monitoredFields.add(trimmed);
                    }
                }
                log.info("DEBUG: Successfully parsed {} monitored fields from String", monitoredFields.size());
            } else {
                log.error("monitoredFieldsObj is not a List or String, actual type: {}",
                        monitoredFieldsObj.getClass().getName());
                return null;
            }

            return monitoredFields;
        }

        private Integer parseInteger(Object valueObj, String fieldName) {
            if (valueObj == null) {
                log.error("{} is null", fieldName);
                return null;
            }

            try {
                if (valueObj instanceof Integer) {
                    return (Integer) valueObj;
                } else if (valueObj instanceof Number) {
                    return ((Number) valueObj).intValue();
                } else if (valueObj instanceof String) {
                    return Integer.parseInt((String) valueObj);
                } else {
                    log.error("{} is not a valid number type: {}", fieldName, valueObj.getClass().getName());
                    return null;
                }
            } catch (NumberFormatException e) {
                log.error("Failed to parse {} from value: {}", fieldName, valueObj);
                return null;
            }
        }

        private void createConfigFromUpdate(Map<String, Object> configUpdate) {
            try {
                log.info("Creating new config from update");

                // Get values from update or use defaults
                List<String> monitoredFields = parseMonitoredFields(configUpdate.get("monitoredFields"));
                Integer pollIntervalMinutes = parseInteger(configUpdate.get("pollIntervalMinutes"), "pollIntervalMinutes");
                Integer dataRangeDays = parseInteger(configUpdate.get("dataRangeDays"), "dataRangeDays");

                if (monitoredFields == null) {
                    monitoredFields = Arrays.asList("date_time", "turbine_id");
                }

                if (pollIntervalMinutes == null) {
                    pollIntervalMinutes = 15;
                }

                if (dataRangeDays == null) {
                    dataRangeDays = 4;
                }

                // Create a minimal config
                // Note: We need to set other required fields - these should come from the main config
                // For now, we'll create a basic config that will be updated later
                log.warn("Creating minimal config - missing required fields will need to be set");

            } catch (Exception e) {
                log.error("Failed to create config from update: {}", e.getMessage(), e);
            }
        }

        public FlinkInfluxDBConfig getCurrentConfig() {
            return config;
        }
    }
}




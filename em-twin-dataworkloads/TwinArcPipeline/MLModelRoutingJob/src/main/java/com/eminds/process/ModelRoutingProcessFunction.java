//working final

package com.eminds.process;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.eminds.config.AppConfig;
import com.eminds.models.ModelConfig;
import com.eminds.models.SensorRecord;
import com.eminds.utils.JsonHelper;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

import java.io.File;
import java.util.*;

public class ModelRoutingProcessFunction
        extends KeyedBroadcastProcessFunction<String, SensorRecord, ModelConfig, String> {

    private final MapStateDescriptor<String, ModelConfig> modelConfigDescriptor;
    private final AppConfig appConfig;
    private final Map<String, Map<String, Double>> windowBuffer = new HashMap<>();

    private final Map<String, Set<String>> processedWindows = new HashMap<>();
    private Map<String, ModelConfig> initialConfigs = new HashMap<>();

    public ModelRoutingProcessFunction(MapStateDescriptor<String, ModelConfig> modelConfigDescriptor,
                                       AppConfig appConfig) {
        this.modelConfigDescriptor = modelConfigDescriptor;
        this.appConfig = appConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        // Load initial configuration from file
        String configPath = appConfig.getModelConfigPath();
        if (configPath != null) {
            try {
                ObjectMapper mapper = new ObjectMapper();
                List<ModelConfig> configs = mapper.readValue(new File(configPath),
                        new TypeReference<List<ModelConfig>>() {
                        });
                for (ModelConfig config : configs) {
                    initialConfigs.put(config.getModelType(), config);
                }
                System.out.println(
                        "Loaded " + initialConfigs.size() + " initial model configurations from " + configPath);
            } catch (Exception e) {
                System.err.println("Failed to load initial model configurations: " + e.getMessage());
                e.printStackTrace();
            }
        }
    }

    @Override
    public void processElement(
            SensorRecord sensorRecord,
            ReadOnlyContext ctx,
            Collector<String> out) throws Exception {

        ReadOnlyBroadcastState<String, ModelConfig> broadcastState = ctx.getBroadcastState(modelConfigDescriptor);

        // Get device/turbine ID
        String deviceId = sensorRecord.getAssetId();
        String timestamp = sensorRecord.getTimestamp();
        String sensorType = sensorRecord.getSensorType();
        Double value = sensorRecord.getValue();

        if (value == null) {
            return; // Skip invalid values
        }

        // Initialize buffer for this timestamp if needed
        windowBuffer.putIfAbsent(timestamp, new HashMap<>());

        // Store value in buffer
        windowBuffer.get(timestamp).put(sensorType, value);

        // Determine which configs to use (Merge Initial and Broadcast)
        Map<String, ModelConfig> activeConfigs = new HashMap<>(initialConfigs);

        // Override with any updates from Broadcast State
        for (Map.Entry<String, ModelConfig> entry : broadcastState.immutableEntries()) {
            activeConfigs.put(entry.getKey(), entry.getValue());
        }

        for (ModelConfig config : activeConfigs.values()) {
            // Check if this timestamp has already been processed for this model
            if (processedWindows.containsKey(timestamp)
                    && processedWindows.get(timestamp).contains(config.getModelType())) {
                continue;
            }

            // Check if ALL of this model's sensor types are present
            boolean hasAllSensors = true;
            for (String modelSensor : config.getSensorTypes()) {
                if (!windowBuffer.get(timestamp).containsKey(modelSensor)) {
                    hasAllSensors = false;
                    break;
                }
            }

            if (hasAllSensors) {
                try {
                    String mlRequest = prepareMLRequest(deviceId, timestamp,
                            windowBuffer.get(timestamp), config);
                    out.collect(mlRequest);

                    // Mark this window as processed for this model
                    processedWindows.putIfAbsent(timestamp, new HashSet<>());
                    processedWindows.get(timestamp).add(config.getModelType());
                } catch (Exception e) {
                    System.err.println("Error generating/collecting request: " + e.getMessage());
                    e.printStackTrace();
                }
            }
        }

        // Clean up old data (keep only last 10 windows)
        if (windowBuffer.size() > 10) {
            String oldestKey = windowBuffer.keySet().stream()
                    .sorted()
                    .findFirst()
                    .orElse(null);
            if (oldestKey != null) {
                windowBuffer.remove(oldestKey);
                processedWindows.remove(oldestKey);
            }
        }
    }

    @Override
    public void processBroadcastElement(
            ModelConfig modelConfig,
            Context ctx,
            Collector<String> out) throws Exception {

        BroadcastState<String, ModelConfig> broadcastState = ctx.getBroadcastState(modelConfigDescriptor);

        ModelConfig existingConfig = broadcastState.get(modelConfig.getModelType());

        if (existingConfig == null || !existingConfig.equals(modelConfig)) {
            broadcastState.put(modelConfig.getModelType(), modelConfig);

            System.out.println("Updated configuration for model: " + modelConfig.getModelName() +
                    " (Type: " + modelConfig.getModelType() + ") with endpoint: " +
                    modelConfig.getEndpointUrl());
            System.out.println("Sensor types: " + modelConfig.getSensorTypes());
        }
    }

    private String prepareMLRequest(String deviceId, String timestamp,
                                    Map<String, Double> measurements,
                                    ModelConfig config) {
        Map<String, Object> rootNode = new HashMap<>();

        // 1. Create Metadata Section
        Map<String, Object> metaData = new HashMap<>();
        metaData.put("model_type", config.getModelType());
        metaData.put("model_name", config.getModelName());
        metaData.put("endpoint_url", config.getEndpointUrl());

        // Add Project and Asset IDs
        metaData.put("project_id", appConfig.getProjectId());
        metaData.put("asset_id", appConfig.getAssetId());

        // Add InfluxDB Configs
        metaData.put("influx_db_url", config.getInfluxDbUrl());
        metaData.put("influx_db_token", config.getInfluxDbToken());
        metaData.put("influx_db_org", config.getInfluxDbOrg());
        metaData.put("influx_db_bucket", config.getInfluxDbBucket());

        rootNode.put("meta", metaData);

        // 2. Create Payload Section
        Map<String, Object> payload = new HashMap<>();
        List<Map<String, Object>> records = new ArrayList<>();
        Map<String, Object> record = new HashMap<>();

        // Map deviceId to turbine_id (integer)
        try {
            record.put("turbine_id", Integer.parseInt(deviceId));
        } catch (NumberFormatException e) {
            record.put("turbine_id", deviceId); // Fallback to string if not int
        }

        // Add project_id to the record as required by the ML endpoint
        record.put("project_id", appConfig.getProjectId());

        // Map timestamp to date_time
        record.put("date_time", timestamp);

        // Add sensor measurements directly to the record (flattened)
        for (String sensorType : config.getSensorTypes()) {
            if (measurements.containsKey(sensorType)) {
                record.put(sensorType, measurements.get(sensorType));
            }
        }

        records.add(record);
        payload.put("records", records);
        rootNode.put("payload", payload);

        return JsonHelper.toJson(rootNode);
    }
}
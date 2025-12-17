//working final

package com.eminds.functions;

import com.eminds.config.DynamicConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

public class ConfigAwareProcessor extends BroadcastProcessFunction<String, DynamicConfig, String> {
    private static final Logger LOG = LoggerFactory.getLogger(ConfigAwareProcessor.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    private final MapStateDescriptor<String, DynamicConfig> configDescriptor;

    public ConfigAwareProcessor(MapStateDescriptor<String, DynamicConfig> configDescriptor) {
        this.configDescriptor = configDescriptor;
    }

    @Override
    public void processElement(String data, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        try {
            // Get latest configuration from broadcast state
            ReadOnlyBroadcastState<String, DynamicConfig> broadcastState =
                    ctx.getBroadcastState(configDescriptor);
            DynamicConfig currentConfig = broadcastState.get("default");

            if (currentConfig == null) {
                LOG.warn("No dynamic configuration available");
                out.collect(data);
                return;
            }

            // Parse the JSON data
            JsonNode dataNode = mapper.readTree(data);

            // Create enhanced message with configuration context
            Map<String, Object> enhancedData = new HashMap<>();
            enhancedData.put("original_data", dataNode);
            enhancedData.put("processing_config", currentConfig.getAllConfigs());
            enhancedData.put("processing_timestamp", Instant.now().toString());

            String enhancedJson = mapper.writeValueAsString(enhancedData);
            out.collect(enhancedJson);

        } catch (Exception e) {
            LOG.error("Error processing data with config: {}", data, e);
            out.collect(data); // Forward original data on error
        }
    }

    @Override
    public void processBroadcastElement(DynamicConfig config, Context ctx, Collector<String> out) throws Exception {
        LOG.info("Received configuration update in processor: {}", config);
        BroadcastState<String, DynamicConfig> broadcastState = ctx.getBroadcastState(configDescriptor);
        broadcastState.put("default", config);
    }
}
//working final

package com.eminds.functions;

import com.eminds.config.DynamicConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class ConfigurationParserFunction extends ProcessFunction<String, DynamicConfig> {
    private static final Logger LOG = LoggerFactory.getLogger(ConfigurationParserFunction.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    @Override
    public void processElement(String value, Context ctx, Collector<DynamicConfig> out) throws Exception {
        try {
            LOG.info("🔧 Parsing configuration message (length: {} chars)", value.length());

            JsonNode configNode = mapper.readTree(value);

            // Check if this is a configuration message
            String configType = configNode.has("configType") ?
                    configNode.get("configType").asText() : "";

            // Accept "pipelineConfig" or if it has flinkNodeId/inputTopic
            boolean isPipelineConfig = "pipelineConfig".equals(configType);
            boolean isDynamicConfig = "dynamicConfig".equals(configType);
            boolean hasFlinkNodeId = configNode.has("flinkNodeId");
            boolean hasInputTopic = configNode.has("inputTopic") || configNode.has("kafkaTopic");

            if (isPipelineConfig || isDynamicConfig || hasFlinkNodeId || hasInputTopic) {
                LOG.info("✅ Valid configuration detected - Type: {}", configType);
                Map<String, String> configMap = new HashMap<>();

                // Parse standard fields
                addConfigIfPresent(configMap, configNode, "flinkNodeId", "node.id");
                addConfigIfPresent(configMap, configNode, "nodeId", "node.id");
                addConfigIfPresent(configMap, configNode, "inputTopic", "input.topic");
                addConfigIfPresent(configMap, configNode, "kafkaUrl", "bootstrap.servers");
                addConfigIfPresent(configMap, configNode, "kafkaTopic", "input.topic");

                // Parse InfluxDB fields
                addConfigIfPresent(configMap, configNode, "influxUrl", "influx.url");
                addConfigIfPresent(configMap, configNode, "influxToken", "influx.token");
                addConfigIfPresent(configMap, configNode, "influxOrg", "influx.org");
                addConfigIfPresent(configMap, configNode, "influxBucket", "influx.bucket");
                addConfigIfPresent(configMap, configNode, "projectId", "project.id");
                addConfigIfPresent(configMap, configNode, "subAssetId", "sub.asset.id");

                // Handle sensorNames array
                if (configNode.has("sensorNames")) {
                    List<String> sensorList = new ArrayList<>();
                    JsonNode sensorsArray = configNode.get("sensorNames");
                    for (JsonNode sensor : sensorsArray) {
                        String sensorName = sensor.asText();
                        if (sensorName != null && !sensorName.trim().isEmpty()) {
                            sensorList.add(sensorName.trim());
                        }
                    }
                    if (!sensorList.isEmpty()) {
                        String sensorColumns = String.join(",", sensorList);
                        configMap.put("sensor.columns", sensorColumns);
                        LOG.info("📊 Sensor columns from sensorNames array: {}", sensorColumns);
                    }
                }

                DynamicConfig dynamicConfig = new DynamicConfig(configMap);
                LOG.info("✅ SUCCESS: Parsed dynamic configuration with {} parameters", configMap.size());
                LOG.info("📋 Configuration keys: {}", configMap.keySet());

                out.collect(dynamicConfig);
            } else {
                LOG.warn("⚠️ Received message is not a valid configuration. ConfigType: {}, HasFlinkNodeId: {}, HasInputTopic: {}",
                        configType, hasFlinkNodeId, hasInputTopic);
            }

        } catch (Exception e) {
            LOG.error("❌ Failed to parse configuration message", e);
            LOG.error("   Message: {}", value);
        }
    }

    private void addConfigIfPresent(Map<String, String> configMap, JsonNode node,
                                    String jsonField, String configKey) {
        if (node.has(jsonField)) {
            JsonNode valueNode = node.get(jsonField);
            if (!valueNode.isNull()) {
                String value = valueNode.asText();
                if (value != null && !value.trim().isEmpty()) {
                    configMap.put(configKey, value.trim());
                    LOG.info("   📍 Mapped {} -> {}: {}", jsonField, configKey,
                            configKey.contains("token") ? "***MASKED***" : value);
                }
            }
        }
    }
}
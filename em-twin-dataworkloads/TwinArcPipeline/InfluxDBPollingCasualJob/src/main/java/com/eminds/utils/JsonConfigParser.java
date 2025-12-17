//working final

package com.eminds.utils;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.HashMap;

/**
 * Utility class for parsing JSON configuration files
 */
public class JsonConfigParser {
    private static final Logger LOG = LoggerFactory.getLogger(JsonConfigParser.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    /**
     * Parse broadcast configuration from JSON file
     */
    public static Map<String, Object> parseBroadcastConfig(String filePath) {
        try {
            File configFile = new File(filePath);
            if (!configFile.exists()) {
                LOG.warn("JSON config file not found: {}", filePath);
                return null;
            }

            JsonNode rootNode = objectMapper.readTree(configFile);
            Map<String, Object> config = new HashMap<>();

            // Parse monitored fields
            if (rootNode.has("monitoredFields")) {
                List<String> fields = new ArrayList<>();
                rootNode.get("monitoredFields").forEach(field -> fields.add(field.asText()));
                config.put("monitoredFields", fields);
            }

            // Parse poll interval
            if (rootNode.has("pollIntervalMinutes")) {
                config.put("pollIntervalMinutes", rootNode.get("pollIntervalMinutes").asInt());
            }

            // Parse data range days
            if (rootNode.has("dataRangeDays")) {
                config.put("dataRangeDays", rootNode.get("dataRangeDays").asInt());
            }

            LOG.info("✅ Successfully parsed JSON config from: {}", filePath);
            LOG.info("   - Monitored fields: {} items",
                    config.containsKey("monitoredFields") ?
                            ((List<?>) config.get("monitoredFields")).size() : 0);
            LOG.info("   - Poll interval: {} minutes", config.get("pollIntervalMinutes"));
            LOG.info("   - Data range: {} days", config.get("dataRangeDays"));

            return config;

        } catch (Exception e) {
            LOG.error("❌ Failed to parse JSON config from {}: {}", filePath, e.getMessage(), e);
            return null;
        }
    }

    /**
     * Parse broadcast configuration from InputStream
     */
    public static Map<String, Object> parseBroadcastConfig(InputStream inputStream) {
        try {
            JsonNode rootNode = objectMapper.readTree(inputStream);
            Map<String, Object> config = new HashMap<>();

            // Parse monitored fields
            if (rootNode.has("monitoredFields")) {
                List<String> fields = new ArrayList<>();
                rootNode.get("monitoredFields").forEach(field -> fields.add(field.asText()));
                config.put("monitoredFields", fields);
            }

            // Parse poll interval
            if (rootNode.has("pollIntervalMinutes")) {
                config.put("pollIntervalMinutes", rootNode.get("pollIntervalMinutes").asInt());
            }

            // Parse data range days
            if (rootNode.has("dataRangeDays")) {
                config.put("dataRangeDays", rootNode.get("dataRangeDays").asInt());
            }

            LOG.info("✅ Successfully parsed JSON config from stream");
            return config;

        } catch (Exception e) {
            LOG.error("❌ Failed to parse JSON config from stream: {}", e.getMessage(), e);
            return null;
        }
    }

    /**
     * Convert map to JSON string
     */
    public static String toJsonString(Map<String, Object> config) {
        try {
            return objectMapper.writeValueAsString(config);
        } catch (Exception e) {
            LOG.error("❌ Failed to convert config to JSON: {}", e.getMessage(), e);
            return "{}";
        }
    }
}

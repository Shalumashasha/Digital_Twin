//working final

package com.eminds.sinks;

import com.eminds.config.AppConfig;
import com.eminds.config.DynamicConfig;
import com.influxdb.client.WriteApi;
import com.influxdb.client.domain.WritePrecision;
import com.influxdb.client.write.Point;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.type.TypeReference;

import java.time.Instant;
import java.util.Map;

public class DynamicInfluxDBSink extends RichSinkFunction<String> {
    private static final Logger LOG = LoggerFactory.getLogger(DynamicInfluxDBSink.class);

    private final AppConfig staticConfig;
    private WriteApi writeApi;
    private ObjectMapper objectMapper;
    private DynamicConfig currentConfig;
    private int recordCount = 0;
    private String currentBucket;

    public DynamicInfluxDBSink(AppConfig staticConfig) {
        this.staticConfig = staticConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        LOG.info("🚀 ========== INITIALIZING DYNAMIC INFLUXDB SINK ==========");
        LOG.info("📊 Static Configuration:");
        LOG.info("   • Influx URL: {}", staticConfig.getInfluxUrl());
        LOG.info("   • Influx Bucket: {}", staticConfig.getInfluxBucket());
        LOG.info("   • Influx Org: {}", staticConfig.getInfluxOrg());
        LOG.info("   • Measurement: {}", staticConfig.getMeasurement());      // Changed
        LOG.info("   • Project ID (Tag): {}", staticConfig.getProjectId());   // Changed
        LOG.info("   • SubAsset ID (Tag): {}", staticConfig.getSubAssetId());

        this.objectMapper = new ObjectMapper();
        this.currentConfig = null;
        this.currentBucket = staticConfig.getInfluxBucket();

        initializeConnection(staticConfig);
    }

    private void initializeConnection(AppConfig config) {
        try {
            LOG.info("🔌 INITIALIZING CONNECTION:");
            LOG.info("   • URL: {}", config.getInfluxUrl());
            LOG.info("   • Bucket: {}", config.getInfluxBucket());
            LOG.info("   • Org: {}", config.getInfluxOrg());

            this.writeApi = InfluxDBConnectionFactory.createWriteApi(
                    config.getInfluxUrl(),
                    config.getInfluxToken(),
                    config.getInfluxOrg(),
                    config.getInfluxBucket()
            );

            LOG.info("✅ CONNECTION INITIALIZED SUCCESSFULLY");
            this.currentBucket = config.getInfluxBucket();

        } catch (Exception e) {
            LOG.error("❌ FAILED TO INITIALIZE CONNECTION: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to initialize InfluxDB connection", e);
        }
    }

    private void updateConnection(DynamicConfig config) {
        try {
            LOG.info("🔄 ========== UPDATING CONNECTION ==========");
            LOG.info("📋 New Configuration:");
            LOG.info("   {}", config.getAllConfigs());

            String influxUrl = config.get("influx.url", staticConfig.getInfluxUrl());
            String influxToken = config.get("influx.token", staticConfig.getInfluxToken());
            String influxOrg = config.get("influx.org", staticConfig.getInfluxOrg());
            String influxBucket = config.get("influx.bucket", staticConfig.getInfluxBucket());

            LOG.info("🔧 Connection Details:");
            LOG.info("   • URL: {}", influxUrl);
            LOG.info("   • Bucket: {} (Current: {})", influxBucket, currentBucket);
            LOG.info("   • Org: {}", influxOrg);
            LOG.info("   • Measurement: {}", config.get("measurement", staticConfig.getMeasurement()));  // Changed
            LOG.info("   • Project ID: {}", config.get("project.id", staticConfig.getProjectId()));      // Changed

            if (influxBucket.equals(currentBucket)) {
                LOG.info("⚠️  Bucket hasn't changed, keeping current connection");
                this.currentConfig = config;
                return;
            }

            LOG.info("📦 Bucket changed from '{}' to '{}'", currentBucket, influxBucket);

            if (writeApi != null) {
                LOG.info("🔄 Closing old InfluxDB connection");
                writeApi.close();
            }

            this.writeApi = InfluxDBConnectionFactory.createWriteApi(
                    influxUrl, influxToken, influxOrg, influxBucket
            );

            this.currentConfig = config;
            this.currentBucket = influxBucket;
            LOG.info("✅ CONNECTION UPDATED SUCCESSFULLY");

        } catch (Exception e) {
            LOG.error("❌ FAILED TO UPDATE CONNECTION: {}", e.getMessage(), e);
            LOG.warn("⚠️  Keeping old connection to bucket: {}", currentBucket);
        }
    }

    @Override
    public void invoke(String value, Context context) {
        recordCount++;
        LOG.info("📥 ========== RECEIVED RECORD #{} ==========", recordCount);
        LOG.info("   Raw data length: {} chars", value.length());

        try {
            Map<String, Object> dataMap = objectMapper.readValue(
                    value, new TypeReference<Map<String, Object>>() {}
            );

            LOG.info("📊 Parsed data keys: {}", dataMap.keySet());

            if (dataMap.containsKey("processing_config")) {
                LOG.info("⚡ CONFIGURATION UPDATE DETECTED");
                @SuppressWarnings("unchecked")
                Map<String, String> configMap = (Map<String, String>) dataMap.get("processing_config");

                DynamicConfig newConfig = new DynamicConfig(configMap);
                if (currentConfig == null ||
                        !newConfig.getAllConfigs().equals(currentConfig.getAllConfigs())) {
                    updateConnection(newConfig);
                } else {
                    LOG.info("⚠️  Configuration hasn't changed");
                }

                @SuppressWarnings("unchecked")
                Map<String, Object> originalData = (Map<String, Object>) dataMap.get("original_data");
                LOG.info("📤 Processing original data");
                processSensorData(originalData);
            } else {
                LOG.info("📤 Processing regular sensor data");
                processSensorData(dataMap);
            }

        } catch (Exception e) {
            LOG.error("❌ ERROR processing record #{}", recordCount, e);
            LOG.error("   Data: {}", value);
        }
    }

    private void processSensorData(Map<String, Object> dataMap) throws Exception {
        String assetId = (String) dataMap.get("asset_id");
        String sensorType = (String) dataMap.get("sensor_type");
        String timestampStr = (String) dataMap.get("timestamp");

        @SuppressWarnings("unchecked")
        Map<String, String> sensorData = (Map<String, String>) dataMap.get("sensor_data");
        String valueStr = sensorData.get("value");

        LOG.info("🔍 SENSOR DATA ANALYSIS:");
        LOG.info("   • Asset ID: {}", assetId);
        LOG.info("   • Sensor Type: {}", sensorType);
        LOG.info("   • Timestamp: {}", timestampStr);
        LOG.info("   • Value: {}", valueStr);
        LOG.info("   • Current Bucket: {}", currentBucket);

        // Use dynamic configuration if available, otherwise use static
        String measurement = (currentConfig != null && currentConfig.containsKey("measurement"))
                ? currentConfig.get("measurement")
                : staticConfig.getMeasurement();

        String projectId = (currentConfig != null && currentConfig.containsKey("project.id"))
                ? currentConfig.get("project.id")
                : staticConfig.getProjectId();

        String subAssetId = (currentConfig != null && currentConfig.containsKey("sub.asset.id"))
                ? currentConfig.get("sub.asset.id")
                : staticConfig.getSubAssetId();

        // Get allowed sensors from config
        String sensorColumns = (currentConfig != null && currentConfig.containsKey("sensor.columns"))
                ? currentConfig.get("sensor.columns")
                : String.join(",", staticConfig.getSensorColumns());

        LOG.info("   • Measurement: {}", measurement);
        LOG.info("   • Project ID (Tag): {}", projectId);
        LOG.info("   • SubAsset ID (Tag): {}", subAssetId);
        LOG.info("   • Allowed Sensors: {}", sensorColumns);
        LOG.info("   • Sensor in allowed list: {}", sensorColumns.contains(sensorType));

        // Check if sensor is in allowed list
        if (!sensorColumns.contains(sensorType)) {
            LOG.warn("❌ SKIPPING - Sensor '{}' not in allowed list", sensorType);
            LOG.warn("   Allowed: {}", sensorColumns);
            return;
        }

        Instant currentTime = Instant.now();
        Instant originalTimestamp = parseOriginalTimestamp(timestampStr);

        // Try to convert to numeric
        Double numericValue = convertToDouble(valueStr);

        // Create Point with measurement name and projectId as tag
        Point point = Point.measurement(measurement)
                .addTag("project_id", projectId)           // Project ID as tag
                .addTag("asset_id", assetId)
                .addTag("sub_asset_id", subAssetId)
                .addTag("sensor_type", sensorType)
                .addField("original_timestamp_ms", originalTimestamp.toEpochMilli())
                .addField("source_timestamp", timestampStr)
                .time(currentTime.toEpochMilli(), WritePrecision.MS);

        if (numericValue != null) {
            point.addField("value", numericValue);
            LOG.info("   • Storing as NUMERIC: {}", numericValue);
        } else {
            point.addField("value_string", valueStr);
            LOG.info("   • Storing as STRING: {}", valueStr);
        }

        try {
            LOG.info("📤 WRITING TO INFLUXDB...");
            LOG.info("   • Bucket: {}", currentBucket);
            LOG.info("   • Measurement: {}", measurement);
            LOG.info("   • Project ID Tag: {}", projectId);
            LOG.info("   • Point: {}", point.toLineProtocol());

            writeApi.writePoint(point);
            LOG.info("✅ SUCCESSFULLY WROTE TO INFLUXDB");
            LOG.info("   • Record #: {}", recordCount);
            LOG.info("   • Bucket: {}", currentBucket);

        } catch (Exception e) {
            LOG.error("❌ FAILED TO WRITE TO INFLUXDB", e);
            LOG.error("   • Bucket: {}", currentBucket);
            LOG.error("   • Error: {}", e.getMessage());
        }
    }

    private Double convertToDouble(String valueStr) {
        if (valueStr == null || valueStr.trim().isEmpty()) {
            return null;
        }
        try {
            return Double.parseDouble(valueStr.trim());
        } catch (NumberFormatException e) {
            LOG.debug("Value is not numeric: '{}'", valueStr);
            return null;
        }
    }

    private Instant parseOriginalTimestamp(String timestampStr) {
        if (timestampStr == null || timestampStr.isEmpty()) {
            return Instant.now();
        }
        try {
            String isoFormat = timestampStr.replace(" ", "T") + "Z";
            return Instant.parse(isoFormat);
        } catch (Exception e) {
            LOG.warn("Could not parse timestamp: {}, using current time", timestampStr);
            return Instant.now();
        }
    }

    @Override
    public void close() throws Exception {
        LOG.info("🛑 ========== CLOSING SINK ==========");
        LOG.info("   Total records processed: {}", recordCount);
        LOG.info("   Final bucket: {}", currentBucket);
        if (writeApi != null) {
            writeApi.close();
            LOG.info("   Write API closed");
        }
    }
}
//working final

package com.eminds.sinks;

import com.eminds.config.AppConfig;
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

public class SimplePassthroughInfluxDBSink extends RichSinkFunction<String> {
    private static final Logger LOG = LoggerFactory.getLogger(SimplePassthroughInfluxDBSink.class);

    private final AppConfig config;
    private WriteApi writeApi;
    private ObjectMapper objectMapper;
    private int recordCount = 0;

    public SimplePassthroughInfluxDBSink(AppConfig config) {
        this.config = config;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        LOG.info("Initializing InfluxDB connection for subtask {}",
                getRuntimeContext().getIndexOfThisSubtask());

        this.objectMapper = new ObjectMapper();
        LOG.info("Initializing InfluxDB connection to: {}", config.getInfluxUrl());

        this.writeApi = InfluxDBConnectionFactory.createWriteApi(
                config.getInfluxUrl(),
                config.getInfluxToken(),
                config.getInfluxOrg(),
                config.getInfluxBucket()
        );

        LOG.info("Successfully initialized InfluxDB sink");
        LOG.info("Measurement: {}", config.getMeasurement());
        LOG.info("Project ID (Tag): {}", config.getProjectId());
    }

    @Override
    public void invoke(String value, Context context) {
        recordCount++;
        try {
            LOG.info("[Record {}] Processing: {}", recordCount, value);

            Map<String, Object> jsonData = objectMapper.readValue(
                    value, new TypeReference<Map<String, Object>>() {}
            );

            String assetId = (String) jsonData.get("asset_id");
            String sensorType = (String) jsonData.get("sensor_type");
            String timestampStr = (String) jsonData.get("timestamp");

            @SuppressWarnings("unchecked")
            Map<String, String> sensorData = (Map<String, String>) jsonData.get("sensor_data");
            String valueStr = sensorData.get("value");

            if (assetId == null || sensorType == null || valueStr == null) {
                LOG.warn("Skipping record with missing required fields: {}", value);
                return;
            }

            Instant currentTime = Instant.now();
            Instant originalTimestamp = parseOriginalTimestamp(timestampStr);

            LOG.info("Asset: {}, Sensor: {}, Value: {}", assetId, sensorType, valueStr);

            Double numericValue = convertToDouble(valueStr);

            // Create Point with projectId as tag
            Point point = Point.measurement(config.getMeasurement())
                    .addTag("project_id", config.getProjectId())   // Project ID as tag
                    .addTag("asset_id", assetId)
                    .addTag("sub_asset_id", config.getSubAssetId())
                    .addTag("sensor_type", sensorType)
                    .addField("original_timestamp_ms", originalTimestamp.toEpochMilli())
                    .addField("source_timestamp", timestampStr)
                    .time(currentTime.toEpochMilli(), WritePrecision.MS);

            if (numericValue != null) {
                point.addField("value", numericValue);
                LOG.info("   - Stored as NUMERIC: {}", numericValue);
            } else {
                point.addField("value_string", valueStr);
                LOG.info("   - Stored as STRING: {}", valueStr);
            }

            writeApi.writePoint(point);

            LOG.info("SUCCESS: Wrote to InfluxDB [Record {}]", recordCount);
            LOG.info("   - Measurement: {}", config.getMeasurement());
            LOG.info("   - Project ID (Tag): {}", config.getProjectId());
            LOG.info("   - TAGS: asset_id={}, sub_asset_id={}, sensor_type={}",
                    assetId, config.getSubAssetId(), sensorType);

        } catch (Exception e) {
            LOG.error("ERROR: Failed to process message [Record {}]: {}", recordCount, value, e);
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
        LOG.info("Closing InfluxDB sink. Total records processed: {}", recordCount);
        if (writeApi != null) {
            writeApi.close();
            LOG.info("InfluxDB write API closed");
        }
    }
}
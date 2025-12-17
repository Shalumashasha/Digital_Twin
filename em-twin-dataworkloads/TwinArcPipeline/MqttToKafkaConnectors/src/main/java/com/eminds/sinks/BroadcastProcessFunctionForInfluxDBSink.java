//working final

package com.eminds.sinks;

import com.eminds.config.OutputConfig;
import com.eminds.data.AssetRecord;
import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.WriteApiBlocking;
import com.influxdb.client.domain.WritePrecision;
import com.influxdb.client.write.Point;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Map;

public class BroadcastProcessFunctionForInfluxDBSink 
        extends BroadcastProcessFunction<AssetRecord, OutputConfig, AssetRecord> {

    private static final Logger LOG = LoggerFactory.getLogger(BroadcastProcessFunctionForInfluxDBSink.class);

    private final String assetId;
    
    // InfluxDB Configuration
    private String influxDbUrl;
    private String influxDbToken;
    private String influxDbOrg;
    private String influxDbBucket;
    private String influxDbMeasurement; // Will default to project ID if not set
    private String influxDbProjectId;

    private transient InfluxDBClient influxDBClient;
    private transient WriteApiBlocking writeApi;

    public BroadcastProcessFunctionForInfluxDBSink(String assetId, 
                                                   String influxDbUrl, 
                                                   String influxDbToken, 
                                                   String influxDbOrg, 
                                                   String influxDbBucket,
                                                   String influxDbMeasurement, 
                                                   String influxDbProjectId) {
        this.assetId = assetId;
        this.influxDbUrl = influxDbUrl;
        this.influxDbToken = influxDbToken;
        this.influxDbOrg = influxDbOrg;
        this.influxDbBucket = influxDbBucket;
        this.influxDbMeasurement = influxDbMeasurement;
        this.influxDbProjectId = influxDbProjectId;
    }

    public static final MapStateDescriptor<String, OutputConfig> OUTPUT_CONFIG_DESCRIPTOR =
            new MapStateDescriptor<>(
                    "output-config-state",
                    TypeInformation.of(String.class),
                    TypeInformation.of(OutputConfig.class)
            );

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        initializeInfluxDBClient();
    }

    private void initializeInfluxDBClient() {
        if (influxDBClient != null) {
            influxDBClient.close();
        }

        if (influxDbUrl != null && !influxDbUrl.isEmpty() && 
            influxDbToken != null && !influxDbToken.isEmpty()) {
            
            try {
                influxDBClient = InfluxDBClientFactory.create(
                        influxDbUrl, 
                        influxDbToken.toCharArray(), 
                        influxDbOrg, 
                        influxDbBucket
                );
                writeApi = influxDBClient.getWriteApiBlocking();
                LOG.info("InfluxDB Client initialized for asset: {}", assetId);
                LOG.info("Url: {}, Org: {}, Bucket: {}, Measurement/ProjectID: {}", 
                        influxDbUrl, influxDbOrg, influxDbBucket, 
                        influxDbMeasurement != null ? influxDbMeasurement : influxDbProjectId);
            } catch (Exception e) {
                LOG.error("Failed to initialize InfluxDB client", e);
            }
        } else {
            LOG.warn("InfluxDB configuration invalid or missing. Sink will be disabled.");
        }
    }

    @Override
    public void close() throws Exception {
        if (influxDBClient != null) {
            influxDBClient.close();
        }
        super.close();
    }

    @Override
    public void processElement(AssetRecord record, 
                               ReadOnlyContext ctx, 
                               Collector<AssetRecord> out) throws Exception {

        if (record == null || record.asset_id == null) {
            return;
        }

        if (!record.asset_id.equals(assetId)) {
            return; // Skip records for other assets if any slip through
        }

        // Check for broadcast config override
        ReadOnlyBroadcastState<String, OutputConfig> broadcastState = 
                ctx.getBroadcastState(OUTPUT_CONFIG_DESCRIPTOR);
        OutputConfig config = broadcastState.get(assetId);
        
        // Determine values to use (broadcast overrides initial)
        String currentMeasurement = (config != null && config.getInfluxDbMeasurement() != null) ? 
                config.getInfluxDbMeasurement() : 
                (influxDbMeasurement != null ? influxDbMeasurement : influxDbProjectId);
                
        // Fallback to project ID if measurement is still null
        if (currentMeasurement == null && config != null) {
             currentMeasurement = config.getInfluxDbProjectId();
        } else if (currentMeasurement == null) {
             currentMeasurement = influxDbProjectId;
        }
        
        // If we still don't have a measurement/project ID, we can't write effectively or use a default
        if (currentMeasurement == null || currentMeasurement.isEmpty()) {
            // LOG.warn("No measurement or project ID configured for InfluxDB write.");
            // Don't spam logs
            return;
        }

        if (writeApi != null) {
            try {
                // influxdb.measurement = project id as per requirement
                // Tag: AssetID
                // Fields: Sensor values
                
                Point point = Point.measurement(currentMeasurement)
                        .addTag("AssetID", record.asset_id)
                        .time(System.currentTimeMillis(), WritePrecision.MS);

                // Add value as field. Record usually has timestamp, sensor_type, value
                // Assuming record.value is the value. 
                // But AssetRecord structure might need checking. 
                // Based on MqttToKafkaConnectors, AssetRecord has:
                // String asset_id; String timestamp; String sensor_type; double value; (hypothetically)
                
                // Let's check AssetRecord definition if needed. 
                // Assuming standard fields from context.
                
                if (record.sensor_type != null && record.sensor_data != null) {
                    String valStr = record.sensor_data.get("value");
                    if (valStr != null) {
                        try {
                            // Try to parse as Double first
                            double val = Double.parseDouble(valStr);
                            point.addField(record.sensor_type, val);
                        } catch (NumberFormatException e) {
                            // Fallback to storing as string
                            point.addField(record.sensor_type, valStr);
                        }
                    }
                }
                
                writeApi.writePoint(point);
                
            } catch (Exception e) {
                LOG.error("Error writing to InfluxDB", e);
            }
        }
    }

    @Override
    public void processBroadcastElement(OutputConfig config, 
                                        Context ctx, 
                                        Collector<AssetRecord> out) throws Exception {
        
        if (config == null || !assetId.equals(config.getAssetId())) {
            return;
        }

        LOG.info("Received broadcast update for InfluxDB config for asset: {}", assetId);

        boolean needsReinit = false;

        if (config.getInfluxDbUrl() != null && !config.getInfluxDbUrl().equals(influxDbUrl)) {
            influxDbUrl = config.getInfluxDbUrl();
            needsReinit = true;
        }
        if (config.getInfluxDbToken() != null && !config.getInfluxDbToken().equals(influxDbToken)) {
            influxDbToken = config.getInfluxDbToken();
            needsReinit = true;
        }
        if (config.getInfluxDbOrg() != null && !config.getInfluxDbOrg().equals(influxDbOrg)) {
            influxDbOrg = config.getInfluxDbOrg();
            needsReinit = true;
        }
        if (config.getInfluxDbBucket() != null && !config.getInfluxDbBucket().equals(influxDbBucket)) {
            influxDbBucket = config.getInfluxDbBucket();
            needsReinit = true;
        }
        
        // These don't need reinit, just state update
        if (config.getInfluxDbMeasurement() != null) {
            influxDbMeasurement = config.getInfluxDbMeasurement();
        }
        if (config.getInfluxDbProjectId() != null) {
            influxDbProjectId = config.getInfluxDbProjectId();
        }

        // Update state
        BroadcastState<String, OutputConfig> broadcastState = 
                ctx.getBroadcastState(OUTPUT_CONFIG_DESCRIPTOR);
        broadcastState.put(assetId, config);
        
        if (needsReinit) {
            LOG.info("InfluxDB connection parameters changed. Re-initializing client...");
            initializeInfluxDBClient();
        }
    }
}

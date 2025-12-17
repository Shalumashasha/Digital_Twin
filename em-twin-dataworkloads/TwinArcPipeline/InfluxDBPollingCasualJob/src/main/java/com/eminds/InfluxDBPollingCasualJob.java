//working final

package com.eminds;

import com.eminds.config.*;
import com.eminds.sinks.MinioSink;
import com.eminds.sources.InfluxDBPollingSource;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

public class InfluxDBPollingCasualJob {
    private static final Logger log = LoggerFactory.getLogger(InfluxDBPollingCasualJob.class);

    public static void main(String[] args) throws Exception {
        log.info("Starting InfluxDB to MinIO Flink Job with Broadcast Stream");
        log.info("==========================================================");

        // Load configuration
        FlinkParameterToolConfigSource configSource = new FlinkParameterToolConfigSource();
        FlinkInfluxDBConfig config = configSource.loadConfig(args);

        if (config == null) {
            log.error("Failed to load configuration");
            System.exit(1);
        }

        // Configure logging if path is provided
        if (config.getLogFilePath() != null && !config.getLogFilePath().isEmpty()) {
            System.setProperty("log.file", config.getLogFilePath());
            try {
                org.apache.logging.log4j.core.LoggerContext ctx =
                        (org.apache.logging.log4j.core.LoggerContext) org.apache.logging.log4j.LogManager.getContext(false);
                ctx.reconfigure();
                log.info("Reconfigured logging to file: {}", config.getLogFilePath());
            } catch (Exception e) {
                log.warn("Failed to reconfigure logging: {}", e.getMessage());
            }
        }

        // Initialize global config state
        ConfigState.setConfig(config);

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(config.getFlinkParallelism());
        env.enableCheckpointing(config.getFlinkCheckpointInterval());

        log.info("Flink environment configured");
        log.info("   - Parallelism: {}", config.getFlinkParallelism());
        log.info("   - Checkpoint interval: {} ms", config.getFlinkCheckpointInterval());

        // 1. Create broadcast stream for dynamic configurations
        log.info("Creating broadcast stream for configuration updates...");
        BroadcastStream<Map<String, Object>> broadcastStream =
                BroadcastConfigSource.createBroadcastStream(env, config);

        // 2. Create InfluxDB source
        log.info("Creating InfluxDB source...");
        DataStream<String> influxData = env
                .addSource(new InfluxDBPollingSource(config))
                .name("InfluxDB Source")
                .setParallelism(1);

        // 3. Process data with broadcast configuration
        log.info("Connecting data processor with broadcast...");
        BroadcastConfigSource.BroadcastConfigProcessor broadcastProcessor =
                new BroadcastConfigSource.BroadcastConfigProcessor(config);

        DataStream<String> processedData = influxData
                .connect(broadcastStream)
                .process(broadcastProcessor)
                .name("Data Processor with Broadcast Config");

        // 4. Print to console for debugging
        if (config.isDebugMode()) {
            processedData.print().name("Console Debug Output");
        }

        // 5. Sink to MinIO
        log.info("Connecting MinIO sink...");
        MinioSink minioSink = new MinioSink(config);

        // Add MinIO sink directly
        processedData.addSink(minioSink).name("MinIO Sink");

        log.info("==========================================================");
        log.info("FLINK JOB CONFIGURATION SUMMARY");
        log.info("==========================================================");
        log.info("DATA SOURCE:");
        log.info("   - InfluxDB URL: {}", config.getInfluxUrl());
        log.info("   - Bucket: {}", config.getInfluxBucket());
        log.info("   - Asset: {}/{}", config.getAssetId(), config.getSubAssetId());
        log.info("   - Measurement: {}", config.getMeasurementId());
        log.info("");
        log.info("BROADCAST CONFIGURATION:");
        log.info("   - Monitored Fields: {} items", config.getMonitoredFields().size());
        log.info("   - Record Threshold: {}", config.getRecordThreshold());
        log.info("   - Slide Step: {}", config.getSlideStep());
        log.info("   - Broadcast Updates: Every {} minutes", config.getBroadcastUpdateInterval());
        log.info("");
        log.info("DATA SINK:");
        log.info("   - MinIO Endpoint: {}", config.getMinioEndpoint());
        log.info("   - Bucket: {}", config.getMinioBucket());
        log.info("   - Base Path: {}", config.getMinioBasePath());
        log.info("");
        log.info("FLINK SETTINGS:");
        log.info("   - Parallelism: {}", config.getFlinkParallelism());
        log.info("   - Checkpointing: {} ms", config.getFlinkCheckpointInterval());
        log.info("   - Logging: {}", config.isLoggingEnabled() ? "ENABLED" : "DISABLED");
        log.info("   - Debug Mode: {}", config.isDebugMode() ? "ENABLED" : "DISABLED");
        log.info("==========================================================");
        log.info("Starting job execution...");
        log.info("==========================================================");

        // Execute the job
        env.execute("InfluxDB to MinIO Pipeline with Broadcast - " +
                config.getAssetId() + "/" + config.getSubAssetId());

        log.info("==========================================================");
        log.info("Flink Job Completed Successfully!");
        log.info("==========================================================");
    }
}

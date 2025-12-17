//working final

package com.eminds;

import com.eminds.config.*;
import com.eminds.functions.*;
import com.eminds.sinks.DynamicInfluxDBSink;
import com.eminds.sources.*;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KafkaToInfluxDBBroadcast {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaToInfluxDBBroadcast.class);

    private static final MapStateDescriptor<String, DynamicConfig> CONFIG_STATE_DESCRIPTOR =
            new MapStateDescriptor<>(
                    "dynamicConfigs",
                    BasicTypeInfo.STRING_TYPE_INFO,
                    TypeInformation.of(new TypeHint<DynamicConfig>() {})
            );

    private static final OutputTag<String> CONFIG_OUTPUT_TAG = new OutputTag<String>("config-output") {};

    public static void main(String[] args) throws Exception {
        LOG.info("🚀 Starting Kafka to InfluxDB Flink Job");

        String configFilePath = parseArguments(args);

        if (configFilePath == null) {
            LOG.error("Usage: flink run <jar-file> <config-file-path>");
            LOG.error("Or: flink run <jar-file> --config.file <config-file-path>");
            System.exit(1);
        }

        FileBasedConfigSource configSource = new FileBasedConfigSource();
        String[] fileArgs = {configFilePath};
        AppConfig config = configSource.loadConfig(fileArgs);
        config.logConfig();

        LOG.info("=== INITIAL CONFIGURATION ===");
        LOG.info("Kafka Input Topic: {}", config.getInputTopic());
        LOG.info("Node ID: {}", config.getNodeId());
        LOG.info("Measurement: {}", config.getMeasurement());        // Changed
        LOG.info("Project ID (Tag): {}", config.getProjectId());     // Changed
        LOG.info("Initial InfluxDB Bucket: {}", config.getInfluxBucket());
        LOG.info("===================================");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(config.getParallelism());
        env.enableCheckpointing(config.getCheckpointIntervalMs());

        LOG.info("Initializing broadcast configuration source...");
        DataStream<String> configSourceStream = env.addSource(
                        new ConfigurationSourceFunction(
                                config.getBroadcastBootstrapServers(),
                                config.getBroadcastTopic()
                        )
                )
                .name("Broadcast Configuration Source")
                .setParallelism(1);

        DataStream<DynamicConfig> configStream = configSourceStream
                .process(new ConfigurationParserFunction())
                .name("Config Parser")
                .setParallelism(1);

        BroadcastStream<DynamicConfig> broadcastConfigStream = configStream
                .broadcast(CONFIG_STATE_DESCRIPTOR);

        LOG.info("Building main Kafka source for topic: {}", config.getInputTopic());
        DataStream<String> kafkaStream = KafkaSourceBuilder.buildKafkaSource(env, config);

        DataStream<String> debugKafkaStream = kafkaStream
                .map(value -> {
                    LOG.info("📥 RAW KAFKA DATA from topic {}: {}", config.getInputTopic(), value);
                    return value;
                })
                .name("Kafka Data Logger")
                .setParallelism(1);

        DataStream<String> filteredStream = debugKafkaStream
                .filter(new NodeFilterFunction(config.getNodeId()))
                .name("Filter by Node ID - " + config.getNodeId());

        KeyedStream<String, String> keyedStream = filteredStream
                .keyBy(value -> {
                    try {
                        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
                        com.fasterxml.jackson.databind.JsonNode node = mapper.readTree(value);
                        String assetId = node.get("asset_id").asText();
                        return assetId;
                    } catch (Exception e) {
                        return "unknown";
                    }
                });

        SingleOutputStreamOperator<String> configuredStream = keyedStream
                .connect(broadcastConfigStream)
                .process(new DynamicConfigProcessor(CONFIG_STATE_DESCRIPTOR, config, CONFIG_OUTPUT_TAG))
                .name("Dynamic Configuration Processor");

        DataStream<String> configUpdateStream = configuredStream
                .getSideOutput(CONFIG_OUTPUT_TAG)
                .map(value -> {
                    LOG.info("⚡ Configuration Update Received: {}", value);
                    return value;
                })
                .name("Config Update Logger");

        SingleOutputStreamOperator<String> processedStream = configuredStream
                .connect(broadcastConfigStream)
                .process(new ConfigAwareProcessor(CONFIG_STATE_DESCRIPTOR))
                .name("Config-Aware Processor");

        processedStream
                .addSink(new DynamicInfluxDBSink(config))
                .name("Dynamic InfluxDB Sink")
                .setParallelism(1);

        LOG.info("================================================");
        LOG.info("Starting Flink Job Execution");
        LOG.info("Job Name: Kafka to InfluxDB with Project ID as Tag");
        LOG.info("Measurement: {}", config.getMeasurement());
        LOG.info("Project ID Tag: {}", config.getProjectId());
        LOG.info("================================================");

        String jobName = String.format("KafkaToInfluxDB-%s-%s",
                config.getNodeId(),
                System.currentTimeMillis());

        env.execute(jobName);

        LOG.info("Flink Job Completed Successfully");
    }

    private static String parseArguments(String[] args) {
        if (args.length == 0) {
            return null;
        }

        if (args[0].startsWith("--") || args[0].startsWith("-")) {
            if (args[0].equals("--config.file") || args[0].equals("-config.file") ||
                    args[0].equals("--config-file") || args[0].equals("-config-file")) {
                if (args.length >= 2) {
                    return args[1];
                }
            }
            return null;
        }

        return args[0];
    }
}
//working final

package com.eminds;

import com.eminds.config.AppConfig;
import com.eminds.models.ModelConfig;
import com.eminds.models.SensorRecord;
import com.eminds.process.ModelRoutingProcessFunction;
import com.eminds.sinks.MLModelSink;
import com.eminds.sources.KafkaModelConfigSource;
import com.eminds.sources.KafkaSensorDataSource;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;

public class MLModelRoutingJob {

        public static void main(String[] args) throws Exception {
                // Load configuration first to setup logging
                ParameterTool params = ParameterTool.fromArgs(args);
                AppConfig appConfig = AppConfig.load(params);

                // Configure Logging before any Flink environment initialization
                configureLogging(appConfig.getLogFile());

                final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
                env.setParallelism(1);

                // Enable checkpointing for production reliability
                env.enableCheckpointing(10000);
                env.getCheckpointConfig().setCheckpointStorage(appConfig.getCheckpointDir());

                // Define broadcast state descriptor
                MapStateDescriptor<String, ModelConfig> modelConfigDescriptor = new MapStateDescriptor<>(
                                "ModelConfig",
                                String.class,
                                ModelConfig.class);

                // Create Kafka consumers
                FlinkKafkaConsumer<SensorRecord> sensorDataConsumer = KafkaSensorDataSource
                                .createSensorDataConsumer(appConfig);

                FlinkKafkaConsumer<ModelConfig> configConsumer = KafkaModelConfigSource.createConfigConsumer(appConfig);

                // Main data stream from Kafka (sensor data)
                DataStream<SensorRecord> sensorDataStream = env
                                .addSource(sensorDataConsumer)
                                .name("kafka-sensor-data-source")
                                .setParallelism(1)
                                .filter(data -> data != null && data.getValue() != null);

                // Broadcast stream from Kafka (model configurations)
                DataStream<ModelConfig> configStream = env
                                .addSource(configConsumer)
                                .name("kafka-config-source")
                                .setParallelism(1)
                                .filter(config -> config != null);

                // Broadcast the configuration stream
                BroadcastStream<ModelConfig> broadcastConfigStream = configStream
                                .broadcast(modelConfigDescriptor);

                System.out.println("Starting Wind Turbine ML Model Routing Job...");
                System.out.println("Listening to topic: " + appConfig.getSensorTopic());
                System.out.println("Configuration topic: " + appConfig.getConfigTopic());
                System.out.println("Checkpoints: " + appConfig.getCheckpointDir());

                // Process main stream with broadcast configuration
                // Key by timestamp to group all sensors for the same time window
                DataStream<String> mlRequestsStream = sensorDataStream
                                .keyBy(SensorRecord::getTimestamp)
                                .connect(broadcastConfigStream)
                                .process(new ModelRoutingProcessFunction(modelConfigDescriptor, appConfig))
                                .name("model-routing-process")
                                .setParallelism(1);

                // Send to ML endpoints
                mlRequestsStream
                                .addSink(new MLModelSink())
                                .name("ml-model-sink")
                                .setParallelism(4);

                // Execute job
                env.execute("Wind Turbine ML Model Routing Job");
        }

        private static void configureLogging(String logFile) {
                System.out.println("Logging configured to: " + logFile);
                System.setProperty("log.file", logFile);
        }
}
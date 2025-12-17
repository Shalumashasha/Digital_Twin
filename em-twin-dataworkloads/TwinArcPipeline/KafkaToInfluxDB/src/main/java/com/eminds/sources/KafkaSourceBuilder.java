//working final

package com.eminds.sources;

import com.eminds.config.AppConfig;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.UUID;

public class KafkaSourceBuilder {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaSourceBuilder.class);

    public static DataStream<String> buildKafkaSource(StreamExecutionEnvironment env, AppConfig config) {
        LOG.info("Building Kafka source for topic: {}", config.getInputTopic());

        Properties props = new Properties();
        props.setProperty("bootstrap.servers", config.getBootstrapServers());
        props.setProperty("group.id", "flink-influxdb-" + config.getNodeId() + "-" + UUID.randomUUID().toString().substring(0, 8));
        props.setProperty("auto.offset.reset", "earliest");
        props.setProperty("enable.auto.commit", "false");

        FlinkKafkaConsumer<String> consumer = new FlinkKafkaConsumer<>(
                config.getInputTopic(),
                new SimpleStringSchema(),
                props
        );
        consumer.setCommitOffsetsOnCheckpoints(true);
        consumer.setStartFromEarliest();

        LOG.info("Kafka source configured successfully");
        return env.addSource(consumer)
                .name("Kafka Source - " + config.getInputTopic())
                .uid("kafka-source-" + config.getNodeId());
    }
}
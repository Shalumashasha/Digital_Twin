//working final

package com.eminds.sources;

import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.UUID;

public class ConfigurationSourceFunction extends RichSourceFunction<String> {
    private static final Logger LOG = LoggerFactory.getLogger(ConfigurationSourceFunction.class);

    private final String bootstrapServers;
    private final String configTopic;
    private volatile boolean running = true;
    private KafkaConsumer<String, String> consumer;

    public ConfigurationSourceFunction(String bootstrapServers, String configTopic) {
        this.bootstrapServers = bootstrapServers;
        this.configTopic = configTopic;
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        LOG.info("Initializing Broadcast Configuration Source");
        LOG.info("  Kafka Bootstrap: {}", bootstrapServers);
        LOG.info("  Configuration Topic: {}", configTopic);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,
                "flink-broadcast-config-" + UUID.randomUUID().toString().substring(0, 8));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "1"); // Process one config at a time

        consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(configTopic));

        LOG.info("Broadcast configuration source initialized successfully");
        LOG.info("Waiting for configuration updates on topic: {}", configTopic);
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        LOG.info("Starting to consume configuration updates...");

        while (running) {
            try {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

                records.forEach(record -> {
                    String configData = record.value();
                    LOG.info("=== NEW CONFIGURATION UPDATE RECEIVED ===");
                    LOG.info("Topic: {}", record.topic());
                    LOG.info("Partition: {}", record.partition());
                    LOG.info("Offset: {}", record.offset());
                    LOG.info("Config Data: {}", configData);
                    LOG.info("========================================");
                    ctx.collect(configData);
                });

                // Commit offsets if needed
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }

                // Sleep for a short period to avoid tight loop
                Thread.sleep(2000);

            } catch (Exception e) {
                LOG.error("Error in configuration source: {}", e.getMessage(), e);
                // Continue running to retry
            }
        }
    }

    @Override
    public void cancel() {
        LOG.info("Cancelling broadcast configuration source");
        running = false;
        if (consumer != null) {
            try {
                consumer.close();
                LOG.info("Kafka consumer closed successfully");
            } catch (Exception e) {
                LOG.error("Error closing Kafka consumer", e);
            }
        }
    }
}
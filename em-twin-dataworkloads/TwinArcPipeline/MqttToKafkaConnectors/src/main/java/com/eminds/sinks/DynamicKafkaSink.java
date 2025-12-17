//working final

package com.eminds.sinks;

import com.eminds.config.OutputConfig;
import com.eminds.data.AssetRecord;
import com.eminds.processors.OutputConfigBroadcastProcessFunction;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Dynamic Kafka Sink that reads configuration from broadcast state
 * Uses BroadcastProcessFunction to receive configuration updates
 */
public class DynamicKafkaSink
        extends KeyedBroadcastProcessFunction<String, AssetRecord, OutputConfig, Void>
        implements CheckpointedFunction, CheckpointListener {

    private static final Logger LOG = LoggerFactory.getLogger(DynamicKafkaSink.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    // Static configuration
    private final String assetId;
    private final String initialKafkaUrl;
    private final String initialKafkaTopic;
    private final String acks;
    private final boolean enableIdempotence;
    private final int retries;
    private final int batchSize;
    private final int lingerMs;
    private final long bufferMemory;
    private final String compressionType;
    private final int maxInFlightRequests;
    private final long transactionTimeout;

    // Dynamic state
    private transient KafkaProducer<String, byte[]> producer;
    private transient boolean transactionOpen = false;
    private transient long recordsSentInCurrentTxn = 0;
    private transient String currentKafkaUrl;
    private transient String currentKafkaTopic;
    private transient boolean configChanged = false;
    private transient boolean hasValidConfig = false;

    // Thread safety
    private transient ReentrantLock configLock;

    // Checkpoint state
    private transient ListState<Long> recordsState;
    private transient ListState<String> kafkaUrlState;
    private transient ListState<String> kafkaTopicState;

    public DynamicKafkaSink(String assetId,
                            String initialKafkaUrl,
                            String initialKafkaTopic,
                            String acks,
                            boolean enableIdempotence,
                            int retries,
                            int batchSize,
                            int lingerMs,
                            long bufferMemory,
                            String compressionType,
                            int maxInFlightRequests,
                            long transactionTimeout) {
        this.assetId = assetId;
        this.initialKafkaUrl = initialKafkaUrl;
        this.initialKafkaTopic = initialKafkaTopic;
        this.acks = acks;
        this.enableIdempotence = enableIdempotence;
        this.retries = retries;
        this.batchSize = batchSize;
        this.lingerMs = lingerMs;
        this.bufferMemory = bufferMemory;
        this.compressionType = compressionType;
        this.maxInFlightRequests = maxInFlightRequests;
        this.transactionTimeout = transactionTimeout;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        configLock = new ReentrantLock();

        LOG.info("=== INITIALIZING DYNAMIC KAFKA SINK WITH BROADCAST ===");
        LOG.info("Asset: {}, Initial URL: '{}', Initial Topic: '{}'",
                assetId, initialKafkaUrl, initialKafkaTopic);

        this.currentKafkaUrl = initialKafkaUrl != null ? initialKafkaUrl.trim() : "";
        this.currentKafkaTopic = initialKafkaTopic != null ? initialKafkaTopic.trim() : "";

        LOG.info("After trimming - URL: '{}', Topic: '{}'",
                currentKafkaUrl, currentKafkaTopic);

        this.hasValidConfig = validateConfig(currentKafkaUrl, currentKafkaTopic);

        if (hasValidConfig) {
            createProducer();
            LOG.info("DynamicKafkaSinkWithBroadcast opened successfully");
        } else {
            LOG.warn("No valid initial Kafka configuration");
        }
    }

    @Override
    public void processElement(AssetRecord record,
                               ReadOnlyContext ctx,
                               org.apache.flink.util.Collector<Void> out) throws Exception {

        // Check broadcast state for configuration
        OutputConfig config = ctx.getBroadcastState(
                        OutputConfigBroadcastProcessFunction.OUTPUT_CONFIG_DESCRIPTOR)
                .get(assetId);

        if (config != null) {
            // Update configuration if changed
            updateConfigFromBroadcast(config);
        }

        if (!hasValidConfig) {
            LOG.debug("No valid Kafka configuration. Dropping record for asset: {}",
                    record.asset_id);
            return;
        }

        configLock.lock();
        try {
            if (configChanged) {
                createProducer();
                configChanged = false;
            }

            if (producer == null) {
                LOG.debug("Producer is null. Creating new one...");
                createProducer();
                if (producer == null) {
                    LOG.warn("Failed to create producer. Dropping record.");
                    return;
                }
            }

            try {
                if (!transactionOpen) {
                    producer.beginTransaction();
                    transactionOpen = true;
                    recordsSentInCurrentTxn = 0;
                    LOG.debug("Started new transaction for topic: {}", currentKafkaTopic);
                }

                byte[] value = mapper.writeValueAsBytes(record);
                String key = record.asset_id + "-" + record.sensor_type;

                ProducerRecord<String, byte[]> producerRecord =
                        new ProducerRecord<>(currentKafkaTopic, key, value);

                Future<RecordMetadata> future = producer.send(producerRecord);
                recordsSentInCurrentTxn++;

                LOG.trace("Sent to Kafka: {} -> {}:{} (txn records: {})",
                        key, currentKafkaUrl, currentKafkaTopic, recordsSentInCurrentTxn);

            } catch (JsonProcessingException e) {
                LOG.error("Failed to serialize record for asset: {}", record.asset_id, e);
            } catch (Exception e) {
                LOG.error("Error sending to Kafka: {}:{}", currentKafkaUrl, currentKafkaTopic, e);

                if (transactionOpen && producer != null) {
                    try {
                        producer.abortTransaction();
                        LOG.warn("Aborted transaction due to send error");
                    } catch (Exception abortEx) {
                        LOG.error("Failed to abort transaction", abortEx);
                    } finally {
                        transactionOpen = false;
                        recordsSentInCurrentTxn = 0;
                    }
                }
            }
        } finally {
            configLock.unlock();
        }
    }

    @Override
    public void processBroadcastElement(OutputConfig config,
                                        Context ctx,
                                        org.apache.flink.util.Collector<Void> out) throws Exception {
        LOG.info("Received broadcast output config for asset: {}", config.getAssetId());

        if (!assetId.equals(config.getAssetId())) {
            LOG.debug("Broadcast config for different asset ({}), expected {}. Skipping.",
                    config.getAssetId(), assetId);
            return;
        }

        BroadcastState<String, OutputConfig> broadcastState =
                ctx.getBroadcastState(OutputConfigBroadcastProcessFunction.OUTPUT_CONFIG_DESCRIPTOR);
        broadcastState.put(config.getAssetId(), config);

        LOG.info("Updated broadcast state with new configuration");
    }

    private void updateConfigFromBroadcast(OutputConfig config) {
        String newKafkaUrl = config.getKafkaUrl();
        String newKafkaTopic = config.getKafkaTopic();

        boolean urlChanged = (newKafkaUrl != null && !newKafkaUrl.equals(currentKafkaUrl));
        boolean topicChanged = (newKafkaTopic != null && !newKafkaTopic.equals(currentKafkaTopic));

        if (urlChanged || topicChanged) {
            LOG.info("Broadcast config detected - updating sink: {}:{}",
                    newKafkaUrl, newKafkaTopic);
            updateConfig(newKafkaUrl, newKafkaTopic);
        }
    }

    private void updateConfig(String newKafkaUrl, String newKafkaTopic) {
        configLock.lock();
        try {
            String safeNewUrl = (newKafkaUrl != null) ? newKafkaUrl.trim() : "";
            String safeNewTopic = (newKafkaTopic != null) ? newKafkaTopic.trim() : "";

            boolean urlChanged = !safeNewUrl.equals(currentKafkaUrl);
            boolean topicChanged = !safeNewTopic.equals(currentKafkaTopic);

            if (urlChanged || topicChanged) {
                LOG.info("Kafka config changed - Old: {}:{}, New: {}:{}",
                        currentKafkaUrl, currentKafkaTopic, safeNewUrl, safeNewTopic);

                this.currentKafkaUrl = safeNewUrl;
                this.currentKafkaTopic = safeNewTopic;
                this.configChanged = true;
                this.hasValidConfig = validateConfig(currentKafkaUrl, currentKafkaTopic);

                if (hasValidConfig) {
                    LOG.info("New config is valid, will recreate producer");
                } else {
                    LOG.warn("New config is invalid");
                }
            }
        } finally {
            configLock.unlock();
        }
    }

    private boolean validateConfig(String url, String topic) {
        if (url == null || url.trim().isEmpty()) {
            LOG.debug("Kafka URL is null or empty: '{}'", url);
            return false;
        }

        if (!url.contains(":") || url.split(":").length < 2) {
            LOG.warn("Kafka URL format invalid. Expected 'host:port', got: '{}'", url);
            return false;
        }

        if (topic == null || topic.trim().isEmpty()) {
            LOG.debug("Kafka topic is null or empty: '{}'", topic);
            return false;
        }

        return true;
    }

    private void createProducer() {
        configLock.lock();
        try {
            if (!validateConfig(currentKafkaUrl, currentKafkaTopic)) {
                LOG.error("Cannot create producer: Invalid configuration");
                hasValidConfig = false;
                return;
            }

            if (producer != null) {
                try {
                    if (transactionOpen) {
                        producer.abortTransaction();
                        transactionOpen = false;
                    }
                    producer.close();
                } catch (Exception e) {
                    LOG.warn("Error closing old producer", e);
                } finally {
                    producer = null;
                }
            }

            Properties props = new Properties();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, currentKafkaUrl);
            props.put(ProducerConfig.ACKS_CONFIG, acks);
            props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, enableIdempotence);
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            props.put(ProducerConfig.RETRIES_CONFIG, retries);
            props.put(ProducerConfig.BATCH_SIZE_CONFIG, batchSize);
            props.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
            props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, bufferMemory);
            props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compressionType);
            props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, maxInFlightRequests);

            String txnId = "flink-dynamic-kafka-" + assetId + "-" + UUID.randomUUID();
            props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, txnId);
            props.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, (int) transactionTimeout);

            producer = new KafkaProducer<>(props);
            producer.initTransactions();

            hasValidConfig = true;
            transactionOpen = false;
            recordsSentInCurrentTxn = 0;
            configChanged = false;

            LOG.info("Successfully created Kafka producer - URL: {}, Topic: {}",
                    currentKafkaUrl, currentKafkaTopic);

        } catch (Exception e) {
            LOG.error("Failed to initialize Kafka producer", e);
            hasValidConfig = false;
            producer = null;
        } finally {
            configLock.unlock();
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        // Implementation similar to DynamicKafkaSink
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        // Implementation similar to DynamicKafkaSink
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) throws Exception {
        // Implementation similar to DynamicKafkaSink
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        // Implementation similar to DynamicKafkaSink
    }

    @Override
    public void close() throws Exception {
        // Implementation similar to DynamicKafkaSink
    }
}
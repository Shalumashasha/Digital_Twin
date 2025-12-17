//working final

package com.eminds.sinks;

import com.eminds.config.OutputConfig;
import com.eminds.data.AssetRecord;
import com.eminds.processors.OutputConfigBroadcastProcessFunction;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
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

import java.util.*;
import java.util.concurrent.Future;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Dynamic Kafka Sink with sensor-based partition routing
 * Each sensor maps to a specific partition for ordering guarantees
 */
public class BroadcastProcessFunctionForSink
        extends KeyedBroadcastProcessFunction<String, AssetRecord, OutputConfig, Void>
        implements CheckpointedFunction, CheckpointListener {

    private static final Logger LOG = LoggerFactory.getLogger(BroadcastProcessFunctionForSink.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    // Configuration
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
    private final List<String> initialSensors;

    // Dynamic state
    private transient KafkaProducer<String, byte[]> producer;
    private transient boolean transactionOpen = false;
    private transient long recordsSentInCurrentTxn = 0;
    private transient String currentKafkaUrl;
    private transient String currentKafkaTopic;
    private transient List<String> currentSensors;
    private transient Map<String, Integer> sensorToPartitionMap;
    private transient boolean configChanged = false;
    private transient boolean hasValidConfig = false;

    // Thread safety
    private transient ReentrantLock configLock;

    // Checkpoint state
    private transient ListState<Long> recordsState;
    private transient ListState<String> kafkaUrlState;
    private transient ListState<String> kafkaTopicState;

    public BroadcastProcessFunctionForSink(String assetId,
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
            long transactionTimeout,
            List<String> initialSensorNames) {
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
        this.initialSensors = initialSensorNames != null ? initialSensorNames : new ArrayList<>();
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        configLock = new ReentrantLock();
        sensorToPartitionMap = new HashMap<>();

        LOG.info("=== SINK INITIALIZATION ===");
        LOG.info("Asset: {}, Subtask: {}", assetId, getRuntimeContext().getIndexOfThisSubtask());
        LOG.info("Initial sensors: {}", initialSensors.size());

        this.currentKafkaUrl = initialKafkaUrl != null ? initialKafkaUrl.trim() : "";
        this.currentKafkaTopic = initialKafkaTopic != null ? initialKafkaTopic.trim() : "";
        this.currentSensors = new ArrayList<>(initialSensors);

        // Build initial sensor-to-partition mapping
        buildSensorPartitionMap(currentSensors);

        this.hasValidConfig = validateConfig(currentKafkaUrl, currentKafkaTopic);

        if (hasValidConfig) {
            createProducer();
            if (producer != null) {
                LOG.info("Sink initialized successfully");
            } else {
                LOG.error("Sink initialization FAILED - Producer could not be created");
                // We don't throw exception here to allow job to continue if this is just a
                // transient issue,
                // or if other sinks are working. Flink will retry if processElement fails.
            }
        } else {
            LOG.warn("No valid initial Kafka configuration");
        }
    }

    @Override
    public void processElement(AssetRecord record,
            ReadOnlyContext ctx,
            org.apache.flink.util.Collector<Void> out) throws Exception {

        // Check broadcast state for configuration
        ReadOnlyBroadcastState<String, OutputConfig> broadcastState = ctx
                .getBroadcastState(OutputConfigBroadcastProcessFunction.OUTPUT_CONFIG_DESCRIPTOR);

        OutputConfig config = broadcastState.get(assetId);

        boolean shouldSend = false;
        String targetTopic = currentKafkaTopic;
        String targetUrl = currentKafkaUrl;
        List<String> targetSensors = currentSensors;

        if (config != null) {
            // Use broadcast configuration
            List<String> sensorNames = config.getSensorNames();
            if (sensorNames != null && sensorNames.contains(record.sensor_type)) {
                shouldSend = true;
                targetSensors = sensorNames;

                String newUrl = config.getKafkaUrl();
                String newTopic = config.getKafkaTopic();

                if (newUrl != null && !newUrl.equals(targetUrl)) {
                    targetUrl = newUrl;
                }
                if (newTopic != null && !newTopic.equals(targetTopic)) {
                    targetTopic = newTopic;
                }
            }
        } else {
            // Use initial configuration
            if (initialSensors.contains(record.sensor_type)) {
                shouldSend = true;
            }
        }

        if (!shouldSend) {
            return;
        }

        // Check if config changed
        boolean urlChanged = !targetUrl.equals(currentKafkaUrl);
        boolean topicChanged = !targetTopic.equals(currentKafkaTopic);
        boolean sensorsChanged = !targetSensors.equals(currentSensors);

        if (urlChanged || topicChanged || sensorsChanged) {
            LOG.info("Configuration change detected:");
            LOG.info("  URL: {} -> {}", currentKafkaUrl, targetUrl);
            LOG.info("  Topic: {} -> {}", currentKafkaTopic, targetTopic);
            LOG.info("  Sensors: {} -> {}", currentSensors.size(), targetSensors.size());

            currentKafkaUrl = targetUrl;
            currentKafkaTopic = targetTopic;
            currentSensors = new ArrayList<>(targetSensors);
            buildSensorPartitionMap(currentSensors);
            configChanged = true;
        }

        configLock.lock();
        try {
            if (configChanged) {
                createProducer();
                configChanged = false;
            }

            if (producer == null) {
                if (!validateConfig(currentKafkaUrl, currentKafkaTopic)) {
                    LOG.warn("Invalid config, cannot create producer");
                    return;
                }
                createProducer();
                if (producer == null) {
                    LOG.warn("Failed to create producer");
                    return;
                }
            }

            try {
                if (!transactionOpen) {
                    producer.beginTransaction();
                    transactionOpen = true;
                    recordsSentInCurrentTxn = 0;
                }

                byte[] value = mapper.writeValueAsBytes(record);
                String key = record.sensor_type;

                // Get partition for this sensor
                Integer partition = sensorToPartitionMap.get(key);
                if (partition == null) {
                    LOG.warn("No partition mapping for sensor: {}. Using hash.", key);
                    partition = Math.abs(key.hashCode()) % currentSensors.size();
                }

                ProducerRecord<String, byte[]> producerRecord = new ProducerRecord<>(
                        currentKafkaTopic,
                        partition,
                        key,
                        value);

                Future<RecordMetadata> future = producer.send(producerRecord);
                recordsSentInCurrentTxn++;

                LOG.trace("Sent: sensor={}, partition={}, topic={}",
                        key, partition, currentKafkaTopic);

            } catch (JsonProcessingException e) {
                LOG.error("Failed to serialize record", e);
            } catch (Exception e) {
                LOG.error("Error sending to Kafka", e);

                if (transactionOpen && producer != null) {
                    try {
                        producer.abortTransaction();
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
        LOG.info("Received broadcast config for asset: {}", config.getAssetId());

        if (!assetId.equals(config.getAssetId())) {
            return;
        }

        ctx.getBroadcastState(OutputConfigBroadcastProcessFunction.OUTPUT_CONFIG_DESCRIPTOR)
                .put(config.getAssetId(), config);

        LOG.info("Broadcast state updated");
    }

    /**
     * Build sensor-to-partition mapping
     * Each sensor gets a unique partition number based on its index
     */
    private void buildSensorPartitionMap(List<String> sensors) {
        sensorToPartitionMap.clear();

        if (sensors == null || sensors.isEmpty()) {
            LOG.warn("No sensors to map to partitions");
            return;
        }

        LOG.info("=== BUILDING SENSOR-PARTITION MAP ===");
        for (int i = 0; i < sensors.size(); i++) {
            String sensor = sensors.get(i);
            sensorToPartitionMap.put(sensor, i);
            LOG.info("  [Partition {}] <- {}", i, sensor);
        }
        LOG.info("Total mappings: {}", sensorToPartitionMap.size());
    }

    private boolean validateConfig(String url, String topic) {
        if (url == null || url.trim().isEmpty()) {
            return false;
        }

        if (!url.contains(":") || url.split(":").length < 2) {
            return false;
        }

        if (topic == null || topic.trim().isEmpty()) {
            return false;
        }

        return true;
    }

    private void createProducer() {
        configLock.lock();
        try {
            if (!validateConfig(currentKafkaUrl, currentKafkaTopic)) {
                LOG.error("Invalid configuration");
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

            String txnId = "flink-kafka-" + assetId + "-" +
                    getRuntimeContext().getIndexOfThisSubtask() + "-" +
                    UUID.randomUUID();
            props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, txnId);
            props.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, (int) transactionTimeout);

            producer = new KafkaProducer<>(props);
            producer.initTransactions();

            hasValidConfig = true;
            transactionOpen = false;
            recordsSentInCurrentTxn = 0;
            configChanged = false;

            LOG.info("Producer created - URL: {}, Topic: {}, Sensors: {}",
                    currentKafkaUrl, currentKafkaTopic, currentSensors.size());

        } catch (org.apache.kafka.common.errors.InterruptException ie) {
            // This happens during job cancellation - log as WARN only
            LOG.warn("Producer creation interrupted (likely job cancellation): {}", ie.getMessage());
            hasValidConfig = false;
            producer = null;
            // Restore interrupted status
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            LOG.error("Failed to create producer", e);
            hasValidConfig = false;
            producer = null;
        } finally {
            configLock.unlock();
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        if (transactionOpen && producer != null) {
            try {
                producer.flush();
            } catch (Exception e) {
                LOG.error("Failed to prepare transaction", e);
                if (producer != null) {
                    producer.abortTransaction();
                }
                transactionOpen = false;
                recordsSentInCurrentTxn = 0;
                throw e;
            }
        }

        if (recordsState != null) {
            recordsState.clear();
            recordsState.add(recordsSentInCurrentTxn);
        }

        if (kafkaUrlState != null) {
            kafkaUrlState.clear();
            kafkaUrlState.add(currentKafkaUrl != null ? currentKafkaUrl : "");
        }

        if (kafkaTopicState != null) {
            kafkaTopicState.clear();
            kafkaTopicState.add(currentKafkaTopic != null ? currentKafkaTopic : "");
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        configLock.lock();
        try {
            if (transactionOpen && producer != null) {
                try {
                    producer.commitTransaction();
                    LOG.debug("Transaction committed ({} records)", recordsSentInCurrentTxn);
                } catch (Exception e) {
                    LOG.error("Failed to commit transaction", e);
                    if (producer != null) {
                        producer.abortTransaction();
                    }
                    throw e;
                } finally {
                    transactionOpen = false;
                    recordsSentInCurrentTxn = 0;
                }
            }
        } finally {
            configLock.unlock();
        }
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) throws Exception {
        configLock.lock();
        try {
            if (transactionOpen && producer != null) {
                try {
                    producer.abortTransaction();
                } catch (Exception e) {
                    LOG.error("Failed to abort transaction", e);
                } finally {
                    transactionOpen = false;
                    recordsSentInCurrentTxn = 0;
                }
            }
        } finally {
            configLock.unlock();
        }
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        ListStateDescriptor<Long> recordsDescriptor = new ListStateDescriptor<>(
                "sink-records", Long.class);
        recordsState = context.getOperatorStateStore().getListState(recordsDescriptor);

        ListStateDescriptor<String> urlDescriptor = new ListStateDescriptor<>(
                "sink-url", String.class);
        kafkaUrlState = context.getOperatorStateStore().getListState(urlDescriptor);

        ListStateDescriptor<String> topicDescriptor = new ListStateDescriptor<>(
                "sink-topic", String.class);
        kafkaTopicState = context.getOperatorStateStore().getListState(topicDescriptor);

        currentKafkaUrl = (initialKafkaUrl != null && !initialKafkaUrl.trim().isEmpty()) ? initialKafkaUrl.trim() : "";
        currentKafkaTopic = (initialKafkaTopic != null && !initialKafkaTopic.trim().isEmpty())
                ? initialKafkaTopic.trim()
                : "";

        hasValidConfig = validateConfig(currentKafkaUrl, currentKafkaTopic);

        if (context.isRestored()) {
            Iterator<String> urlIterator = kafkaUrlState.get().iterator();
            if (urlIterator.hasNext()) {
                String restoredUrl = urlIterator.next();
                if (restoredUrl != null && !restoredUrl.trim().isEmpty()) {
                    currentKafkaUrl = restoredUrl.trim();
                }
            }

            Iterator<String> topicIterator = kafkaTopicState.get().iterator();
            if (topicIterator.hasNext()) {
                String restoredTopic = topicIterator.next();
                if (restoredTopic != null && !restoredTopic.trim().isEmpty()) {
                    currentKafkaTopic = restoredTopic.trim();
                }
            }

            hasValidConfig = validateConfig(currentKafkaUrl, currentKafkaTopic);
            LOG.info("State restored");
        }
    }

    @Override
    public void close() throws Exception {
        if (configLock != null) {
            configLock.lock();
            try {
                if (producer != null) {
                    try {
                        if (transactionOpen) {
                            producer.abortTransaction();
                            transactionOpen = false;
                        }
                        producer.close();
                    } catch (Exception e) {
                        LOG.error("Error closing producer", e);
                    } finally {
                        producer = null;
                    }
                }
            } finally {
                configLock.unlock();
            }
        }
    }
}
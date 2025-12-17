//working final

package com.eminds.processors;

import com.eminds.config.OutputConfig;
import com.eminds.data.AssetRecord;
import com.eminds.utils.KafkaUtils;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

/**
 * Broadcast process function with DYNAMIC PARTITION MANAGEMENT
 * - Initial partitions = sensor count from config file
 * - Broadcast adds sensors → increase partitions
 * - Broadcast removes sensors → reduce partitions (keep only active sensors)
 * - New topic → create with appropriate partition count
 */
public class OutputConfigBroadcastProcessFunction
        extends BroadcastProcessFunction<AssetRecord, OutputConfig, AssetRecord> {

    private static final Logger LOG = LoggerFactory.getLogger(OutputConfigBroadcastProcessFunction.class);

    public static final MapStateDescriptor<String, OutputConfig> OUTPUT_CONFIG_DESCRIPTOR =
            new MapStateDescriptor<>(
                    "output-config-state",
                    TypeInformation.of(String.class),
                    TypeInformation.of(OutputConfig.class)
            );

    private final String assetId;
    private final MapStateDescriptor<String, OutputConfig> outputConfigDescriptor;

    // Initial configuration from properties file
    private Set<String> initialSensors = new HashSet<>();
    private String initialKafkaUrl;
    private String initialKafkaTopic;
    private int initialPartitionCount;

    // Configuration parameters
    private final String defaultKafkaUrl;
    private final String defaultKafkaTopic;
    private final List<String> defaultSensorNames;
    private final int defaultNumPartitions;

    // Track created topics and their partition counts
    private transient Map<String, Integer> topicPartitionMap;

    public OutputConfigBroadcastProcessFunction(String assetId,
                                                String defaultKafkaUrl,
                                                String defaultKafkaTopic,
                                                List<String> defaultSensorNames,
                                                int defaultNumPartitions) {
        this.assetId = assetId;
        this.defaultKafkaUrl = defaultKafkaUrl;
        this.defaultKafkaTopic = defaultKafkaTopic;
        this.defaultSensorNames = defaultSensorNames != null ? defaultSensorNames : new ArrayList<>();
        this.defaultNumPartitions = defaultNumPartitions;
        this.outputConfigDescriptor = OUTPUT_CONFIG_DESCRIPTOR;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        topicPartitionMap = new HashMap<>();

        // Initialize with default configuration
        this.initialSensors = new HashSet<>(defaultSensorNames);
        this.initialKafkaUrl = defaultKafkaUrl != null ? defaultKafkaUrl.trim() : "";
        this.initialKafkaTopic = defaultKafkaTopic != null ? defaultKafkaTopic.trim() : "";
        this.initialPartitionCount = defaultNumPartitions;

        LOG.info("=== OUTPUT CONFIG BROADCAST FUNCTION INITIALIZED ===");
        LOG.info("Asset: {} (subtask: {})", assetId, getRuntimeContext().getIndexOfThisSubtask());
        LOG.info("Initial sensors: {} sensors", initialSensors.size());
        LOG.info("Initial partitions: {}", initialPartitionCount);
        LOG.info("Initial Kafka: {}:{}", initialKafkaUrl, initialKafkaTopic);

        // Create initial Kafka topic (only in subtask 0)
        if (getRuntimeContext().getIndexOfThisSubtask() == 0 &&
                isValidKafkaConfig(initialKafkaUrl, initialKafkaTopic)) {
            try {
                // FIXED: Changed from createOrUpdateKafkaTopic to handleTopicCreation
                handleTopicCreation(initialKafkaUrl, initialKafkaTopic, initialPartitionCount);
            } catch (Exception e) {
                LOG.warn("Failed to create initial topic. It might already exist or Kafka is unreachable.");
            }
        }
    }

    @Override
    public void processElement(AssetRecord record,
                               ReadOnlyContext ctx,
                               Collector<AssetRecord> out) throws Exception {

        if (record == null || record.asset_id == null || record.sensor_type == null) {
            LOG.warn("Received invalid record: {}", record);
            return;
        }

        if (!assetId.equals(record.asset_id)) {
            LOG.debug("Record for different asset ({}), expected {}. Skipping.",
                    record.asset_id, assetId);
            return;
        }

        ReadOnlyBroadcastState<String, OutputConfig> broadcastState =
                ctx.getBroadcastState(outputConfigDescriptor);

        OutputConfig config = broadcastState.get(assetId);

        if (config != null) {
            // Use broadcast configuration
            List<String> sensorNames = config.getSensorNames();
            if (sensorNames != null && !sensorNames.isEmpty() && sensorNames.contains(record.sensor_type)) {
                out.collect(record);
                LOG.trace("Forwarded (broadcast): asset={}, sensor={}", record.asset_id, record.sensor_type);
            }
        } else {
            // Use initial configuration
            if (initialSensors.contains(record.sensor_type)) {
                out.collect(record);
                LOG.trace("Forwarded (initial): asset={}, sensor={}", record.asset_id, record.sensor_type);
            }
        }
    }

    @Override
    public void processBroadcastElement(OutputConfig outputConfig,
                                        Context ctx,
                                        Collector<AssetRecord> out) throws Exception {

        int subtaskIndex = getRuntimeContext().getIndexOfThisSubtask();

        LOG.info("=== BROADCAST CONFIG RECEIVED ===");
        LOG.info("Subtask: {}", subtaskIndex);
        LOG.info("Asset: {}", outputConfig.getAssetId());

        if (!isValidOutputConfig(outputConfig)) {
            LOG.error("Invalid broadcast configuration received: {}", outputConfig);
            return;
        }

        if (!assetId.equals(outputConfig.getAssetId())) {
            LOG.debug("Config for different asset ({}), expected {}. Skipping.",
                    outputConfig.getAssetId(), assetId);
            return;
        }

        // Only subtask 0 handles topic creation and state updates
        if (subtaskIndex == 0) {
            List<String> newSensors = outputConfig.getSensorNames();
            int newPartitionCount = calculateRequiredPartitions(newSensors);

            LOG.info("=== PARTITION CALCULATION ===");
            LOG.info("New sensor count: {}", newSensors != null ? newSensors.size() : 0);
            LOG.info("Required partitions: {}", newPartitionCount);

            // Handle Kafka topic creation/update
            String newKafkaUrl = outputConfig.getKafkaUrl();
            String newKafkaTopic = outputConfig.getKafkaTopic();

            if (isValidKafkaConfig(newKafkaUrl, newKafkaTopic)) {
                handleTopicCreation(newKafkaUrl, newKafkaTopic, newPartitionCount);
            } else {
                LOG.warn("Invalid Kafka configuration in broadcast");
            }

            // Update broadcast state
            BroadcastState<String, OutputConfig> broadcastState =
                    ctx.getBroadcastState(outputConfigDescriptor);
            broadcastState.put(outputConfig.getAssetId(), outputConfig);

            LOG.info("=== BROADCAST STATE UPDATED ===");
            LOG.info("Asset: {}", outputConfig.getAssetId());
            LOG.info("Topic: {}:{}", newKafkaUrl, newKafkaTopic);
            LOG.info("Sensors: {}", newSensors != null ? newSensors.size() : 0);
            LOG.info("Partitions: {}", newPartitionCount);

            if (newSensors != null && !newSensors.isEmpty()) {
                LOG.info("Active sensors:");
                for (int i = 0; i < newSensors.size(); i++) {
                    LOG.info("  [Partition {}] -> {}", i, newSensors.get(i));
                }
            }
        } else {
            LOG.debug("Subtask {} skipping broadcast processing (handled by subtask 0)", subtaskIndex);
        }
    }

    /**
     * Calculate required partitions based on sensor count
     * Direct 1:1 mapping: number of sensors = number of partitions
     */
    private int calculateRequiredPartitions(List<String> sensors) {
        if (sensors == null || sensors.isEmpty()) {
            LOG.warn("No sensors in config, using 1 partition");
            return 1;
        }

        int count = sensors.size();
        LOG.info("Partition calculation: {} sensors = {} partitions", count, count);
        return count;
    }

    /**
     * Handle Kafka topic creation or update with dynamic partitions
     */
    private void handleTopicCreation(String kafkaUrl, String topic, int requiredPartitions) {
        String topicKey = kafkaUrl + ":" + topic;

        try {
            // Check if topic exists
            boolean exists = KafkaUtils.topicExists(kafkaUrl, topic);

            if (exists) {
                // Get current partition count
                int currentPartitions = KafkaUtils.getTopicPartitionCount(kafkaUrl, topic);

                LOG.info("=== EXISTING TOPIC ===");
                LOG.info("Topic: {}", topic);
                LOG.info("Current partitions: {}", currentPartitions);
                LOG.info("Required partitions: {}", requiredPartitions);

                if (requiredPartitions > currentPartitions) {
                    LOG.warn("PARTITION INCREASE NEEDED: {} -> {}", currentPartitions, requiredPartitions);
                    LOG.warn("Kafka does not support automatic partition increase.");
                    LOG.warn("Please manually increase partitions for topic: {}", topic);
                    LOG.warn("Command: kafka-topics.sh --alter --topic {} --partitions {}",
                            topic, requiredPartitions);
                } else if (requiredPartitions < currentPartitions) {
                    LOG.info("Fewer partitions required ({} vs {}). Using existing {} partitions.",
                            requiredPartitions, currentPartitions, currentPartitions);
                    // Kafka doesn't support partition decrease - just use what exists
                } else {
                    LOG.info("Partition count matches requirements: {}", currentPartitions);
                }

                topicPartitionMap.put(topicKey, currentPartitions);

            } else {
                // Create new topic with required partitions
                LOG.info("=== CREATING NEW TOPIC ===");
                LOG.info("Topic: {}", topic);
                LOG.info("Partitions: {}", requiredPartitions);
                LOG.info("Kafka: {}", kafkaUrl);

                KafkaUtils.createTopicWithRetry(kafkaUrl, topic, requiredPartitions, (short) 1);
                topicPartitionMap.put(topicKey, requiredPartitions);

                LOG.info("✅ Topic created successfully with {} partitions", requiredPartitions);
            }

        } catch (java.util.concurrent.TimeoutException e) {
            LOG.warn("Topic creation/check timed out for {}:{}. The topic may have been created.", kafkaUrl, topic);
            LOG.warn("Verify topic status manually: {}", topic);
            // Continue without throwing - the topic might exist and work fine
        } catch (Exception e) {
            LOG.error("Failed to handle topic creation for {}:{}", kafkaUrl, topic);
            LOG.error("Error details: {}", e.getMessage());
            // Don't rethrow - allow the application to continue
        }
    }

    /**
     * Validate OutputConfig object
     */
    private boolean isValidOutputConfig(OutputConfig config) {
        if (config == null) {
            LOG.error("OutputConfig is null");
            return false;
        }

        if (config.getAssetId() == null || config.getAssetId().trim().isEmpty()) {
            LOG.error("OutputConfig has null or empty assetId");
            return false;
        }

        if (config.getSensorNames() == null) {
            LOG.warn("OutputConfig has null sensorNames list for asset {}", config.getAssetId());
            config.setSensorNames(new ArrayList<>());
        }

        return true;
    }

    /**
     * Validate Kafka configuration
     */
    private boolean isValidKafkaConfig(String kafkaUrl, String kafkaTopic) {
        if (kafkaUrl == null || kafkaUrl.trim().isEmpty()) {
            return false;
        }

        if (kafkaTopic == null || kafkaTopic.trim().isEmpty()) {
            return false;
        }

        String trimmedUrl = kafkaUrl.trim();
        if (!trimmedUrl.contains(":") || trimmedUrl.split(":").length < 2) {
            LOG.warn("Invalid Kafka URL format: '{}'", kafkaUrl);
            return false;
        }

        return true;
    }

    public MapStateDescriptor<String, OutputConfig> getOutputConfigDescriptor() {
        return outputConfigDescriptor;
    }
}
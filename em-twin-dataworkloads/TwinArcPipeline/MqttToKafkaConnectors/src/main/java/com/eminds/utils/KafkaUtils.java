//working final

package com.eminds.utils;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.TopicExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Enhanced KafkaUtils with dynamic partition management
 */
public class KafkaUtils {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaUtils.class);

    // Singleton AdminClients per bootstrap server
    private static final Map<String, AdminClient> adminClients = new ConcurrentHashMap<>();
    private static final Map<String, Long> clientLastUsed = new ConcurrentHashMap<>();
    private static final long CLIENT_TIMEOUT_MS = 300000; // 5 minutes

    // Default configuration - Increased timeouts for reliability
    private static final int DEFAULT_REQUEST_TIMEOUT_MS = 30000; // 30 seconds (was 5s)
    private static final int DEFAULT_API_TIMEOUT_MS = 60000; // 60 seconds for overall operation
    private static final short DEFAULT_REPLICATION_FACTOR = 1;

    // Topic creation cache
    private static final Set<String> topicCreationInProgress = ConcurrentHashMap.newKeySet();
    private static final Map<String, Integer> topicPartitionCache = new ConcurrentHashMap<>();

    /**
     * Get or create singleton AdminClient for bootstrap servers
     */
    private static synchronized AdminClient getAdminClient(String bootstrapServers) {
        cleanupOldClients();

        AdminClient client = adminClients.get(bootstrapServers);

        if (client == null) {
            Properties props = createAdminClientProperties(bootstrapServers);
            client = AdminClient.create(props);
            adminClients.put(bootstrapServers, client);
            LOG.debug("Created new AdminClient for {}", bootstrapServers);
        }

        clientLastUsed.put(bootstrapServers, System.currentTimeMillis());
        return client;
    }

    /**
     * Cleanup old AdminClients
     */
    private static synchronized void cleanupOldClients() {
        long now = System.currentTimeMillis();
        List<String> toRemove = new ArrayList<>();

        for (Map.Entry<String, Long> entry : clientLastUsed.entrySet()) {
            if (now - entry.getValue() > CLIENT_TIMEOUT_MS) {
                toRemove.add(entry.getKey());
            }
        }

        for (String server : toRemove) {
            AdminClient client = adminClients.remove(server);
            if (client != null) {
                try {
                    client.close(java.time.Duration.ofSeconds(5));
                    LOG.debug("Closed unused AdminClient for {}", server);
                } catch (Exception e) {
                    LOG.warn("Error closing AdminClient for {}", server, e);
                }
            }
            clientLastUsed.remove(server);
        }
    }

    /**
     * Create Kafka topic with specified partition count
     * Handles partition count validation and increase requests
     */
    public static void createTopicWithRetry(String bootstrapServers,
            String topicName,
            int numPartitions,
            short replicationFactor)
            throws Exception {

        validateTopicCreationParams(bootstrapServers, topicName, numPartitions, replicationFactor);

        String topicKey = bootstrapServers + ":" + topicName;

        // Check if creation is in progress
        if (!topicCreationInProgress.add(topicKey)) {
            LOG.debug("Topic {} creation already in progress, waiting", topicName);
            Thread.sleep(1000);
            return;
        }

        try {
            LOG.info("=== TOPIC CREATION REQUEST ===");
            LOG.info("Topic: {}", topicName);
            LOG.info("Bootstrap: {}", bootstrapServers);
            LOG.info("Partitions: {}", numPartitions);
            LOG.info("Replication: {}", replicationFactor);

            AdminClient adminClient = getAdminClient(bootstrapServers);

            // Check if topic exists
            if (topicExists(adminClient, topicName)) {
                int currentPartitions = getTopicPartitionCount(adminClient, topicName);

                LOG.info("Topic {} already exists with {} partitions", topicName, currentPartitions);

                if (numPartitions > currentPartitions) {
                    LOG.warn("=== PARTITION INCREASE REQUESTED ===");
                    LOG.warn("Topic: {}", topicName);
                    LOG.warn("Current: {} partitions", currentPartitions);
                    LOG.warn("Requested: {} partitions", numPartitions);
                    LOG.warn("Increase: +{} partitions", numPartitions - currentPartitions);
                    LOG.warn("");
                    LOG.warn("⚠️  ACTION REQUIRED:");
                    LOG.warn("Kafka does not support automatic partition increase.");
                    LOG.warn("Please run the following command manually:");
                    LOG.warn("");
                    LOG.warn("kafka-topics.sh --alter --bootstrap-server {} --topic {} --partitions {}",
                            bootstrapServers, topicName, numPartitions);
                    LOG.warn("");
                    LOG.warn("Or use Kafka UI/Manager to increase partitions.");

                    // Cache current partition count
                    topicPartitionCache.put(topicKey, currentPartitions);

                } else if (numPartitions < currentPartitions) {
                    LOG.info("Topic has more partitions ({}) than requested ({}). Using existing.",
                            currentPartitions, numPartitions);
                    topicPartitionCache.put(topicKey, currentPartitions);
                } else {
                    LOG.info("Topic partition count matches request: {}", currentPartitions);
                    topicPartitionCache.put(topicKey, currentPartitions);
                }

                logTopicDetails(adminClient, topicName);
                return;
            }

            // Create new topic
            NewTopic newTopic = new NewTopic(topicName, numPartitions, replicationFactor);

            try {
                adminClient.createTopics(Collections.singleton(newTopic))
                        .all()
                        .get(30, TimeUnit.SECONDS); // Increased from 10s to 30s

                LOG.info("✅ Successfully created topic: {}", topicName);
                LOG.info("   Partitions: {}", numPartitions);
                LOG.info("   Replication: {}", replicationFactor);

                topicPartitionCache.put(topicKey, numPartitions);
                logTopicDetails(adminClient, topicName);

            } catch (ExecutionException e) {
                if (e.getCause() instanceof TopicExistsException) {
                    LOG.info("Topic {} already exists (detected during creation)", topicName);
                    int currentPartitions = getTopicPartitionCount(adminClient, topicName);
                    topicPartitionCache.put(topicKey, currentPartitions);
                } else {
                    throw e;
                }
            }

        } catch (TopicExistsException e) {
            LOG.info("Topic {} already exists", topicName);
        } catch (java.util.concurrent.TimeoutException e) {
            LOG.warn("Topic creation timed out for {}. The topic may have been created. Verify with Kafka.", topicName);
            LOG.warn("Timeout details: {}", e.getMessage());
            // Don't throw - topic might actually exist
        } catch (Exception e) {
            LOG.error("Failed to create topic {}: {}", topicName, extractErrorMessage(e));
            throw e;
        } finally {
            topicCreationInProgress.remove(topicKey);
        }
    }

    /**
     * Check if topic exists
     */
    public static boolean topicExists(String bootstrapServers, String topicName) {
        if (bootstrapServers == null || bootstrapServers.trim().isEmpty() ||
                topicName == null || topicName.trim().isEmpty()) {
            return false;
        }

        try {
            AdminClient adminClient = getAdminClient(bootstrapServers);
            return topicExists(adminClient, topicName);
        } catch (Exception e) {
            LOG.warn("Error checking if topic exists: {}", extractErrorMessage(e));
            return false;
        }
    }

    /**
     * Get topic partition count
     */
    public static int getTopicPartitionCount(String bootstrapServers, String topicName) {
        String topicKey = bootstrapServers + ":" + topicName;

        // Check cache first
        Integer cached = topicPartitionCache.get(topicKey);
        if (cached != null) {
            return cached;
        }

        try {
            AdminClient adminClient = getAdminClient(bootstrapServers);
            int count = getTopicPartitionCount(adminClient, topicName);
            topicPartitionCache.put(topicKey, count);
            return count;
        } catch (Exception e) {
            LOG.warn("Failed to get partition count for topic {}: {}",
                    topicName, extractErrorMessage(e));
            return 1; // Default
        }
    }

    /**
     * Validate Kafka connection
     */
    public static boolean validateKafkaConnection(String bootstrapServers) {
        if (bootstrapServers == null || bootstrapServers.trim().isEmpty()) {
            return false;
        }

        try {
            AdminClient adminClient = getAdminClient(bootstrapServers);
            adminClient.listTopics()
                    .names()
                    .get(10, TimeUnit.SECONDS); // Increased from 3s to 10s
            return true;
        } catch (Exception e) {
            LOG.warn("Failed to connect to Kafka: {}", extractErrorMessage(e));
            return false;
        }
    }

    /**
     * Get detailed topic information
     */
    public static String getTopicDetails(String bootstrapServers, String topicName) {
        if (!validateKafkaConnection(bootstrapServers)) {
            return "Kafka connection failed";
        }

        try {
            AdminClient adminClient = getAdminClient(bootstrapServers);

            if (!topicExists(adminClient, topicName)) {
                return String.format("Topic '%s' does not exist", topicName);
            }

            Map<String, KafkaFuture<TopicDescription>> topics = adminClient
                    .describeTopics(Collections.singleton(topicName)).values();

            TopicDescription description = topics.get(topicName).get(5, TimeUnit.SECONDS);
            return String.format("Topic: %s, Partitions: %d, Replication: %d",
                    description.name(),
                    description.partitions().size(),
                    description.partitions().get(0).replicas().size());

        } catch (Exception e) {
            return String.format("Error: %s", extractErrorMessage(e));
        }
    }

    /**
     * Clear partition cache for a topic
     */
    public static void clearPartitionCache(String bootstrapServers, String topicName) {
        String topicKey = bootstrapServers + ":" + topicName;
        topicPartitionCache.remove(topicKey);
        LOG.debug("Cleared partition cache for {}", topicKey);
    }

    // ========== PRIVATE HELPER METHODS ==========

    private static boolean topicExists(AdminClient adminClient, String topicName)
            throws ExecutionException, InterruptedException {
        try {
            return adminClient.listTopics()
                    .names()
                    .get(5, TimeUnit.SECONDS)
                    .contains(topicName);
        } catch (Exception e) {
            return false;
        }
    }

    private static int getTopicPartitionCount(AdminClient adminClient, String topicName)
            throws Exception {
        Map<String, KafkaFuture<TopicDescription>> topics = adminClient.describeTopics(Collections.singleton(topicName))
                .values();

        TopicDescription description = topics.get(topicName).get(5, TimeUnit.SECONDS);
        return description.partitions().size();
    }

    private static void logTopicDetails(AdminClient adminClient, String topicName) {
        try {
            Map<String, KafkaFuture<TopicDescription>> topics = adminClient
                    .describeTopics(Collections.singleton(topicName)).values();

            TopicDescription description = topics.get(topicName).get(5, TimeUnit.SECONDS);
            LOG.info("=== TOPIC DETAILS ===");
            LOG.info("Name: {}", description.name());
            LOG.info("Partitions: {}", description.partitions().size());
            LOG.info("Replication: {}", description.partitions().get(0).replicas().size());
            LOG.info("Internal: {}", description.isInternal());
        } catch (Exception e) {
            LOG.debug("Could not retrieve topic details: {}", extractErrorMessage(e));
        }
    }

    private static void validateTopicCreationParams(String bootstrapServers,
            String topicName,
            int numPartitions,
            short replicationFactor) {
        if (bootstrapServers == null || bootstrapServers.trim().isEmpty()) {
            throw new IllegalArgumentException("Bootstrap servers cannot be null or empty");
        }

        if (topicName == null || topicName.trim().isEmpty()) {
            throw new IllegalArgumentException("Topic name cannot be null or empty");
        }

        if (numPartitions <= 0) {
            throw new IllegalArgumentException("Partitions must be positive");
        }

        if (replicationFactor <= 0) {
            throw new IllegalArgumentException("Replication factor must be positive");
        }

        if (topicName.length() > 249) {
            throw new IllegalArgumentException("Topic name too long (max 249 chars)");
        }

        if (!topicName.matches("[a-zA-Z0-9._-]+")) {
            throw new IllegalArgumentException("Invalid topic name format");
        }
    }

    private static Properties createAdminClientProperties(String bootstrapServers) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, DEFAULT_REQUEST_TIMEOUT_MS);
        // props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,
        // DEFAULT_API_TIMEOUT_MS);
        props.put(AdminClientConfig.RETRIES_CONFIG, 3); // Retry up to 3 times
        props.put(AdminClientConfig.CLIENT_ID_CONFIG,
                "flink-kafka-utils-" + Thread.currentThread().getId());
        return props;
    }

    private static String extractErrorMessage(Exception e) {
        if (e == null)
            return "Unknown error";

        String message = e.getMessage();
        if (message != null && !message.isEmpty()) {
            return message;
        }

        Throwable cause = e.getCause();
        while (cause != null) {
            if (cause.getMessage() != null && !cause.getMessage().isEmpty()) {
                return cause.getMessage();
            }
            cause = cause.getCause();
        }

        return e.getClass().getSimpleName();
    }

    /**
     * Shutdown all AdminClients
     */
    public static synchronized void shutdown() {
        LOG.info("Shutting down all AdminClients");
        for (Map.Entry<String, AdminClient> entry : adminClients.entrySet()) {
            try {
                entry.getValue().close(java.time.Duration.ofSeconds(5));
            } catch (Exception e) {
                LOG.warn("Error closing AdminClient", e);
            }
        }
        adminClients.clear();
        clientLastUsed.clear();
        topicCreationInProgress.clear();
        topicPartitionCache.clear();
    }
}
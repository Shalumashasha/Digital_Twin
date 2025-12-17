//working final

package com.eminds.sources;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.eclipse.paho.client.mqttv3.*;
import org.eclipse.paho.client.mqttv3.persist.MqttDefaultFilePersistence;
import com.eminds.data.AssetRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

public class MqttSensorSource extends RichSourceFunction<AssetRecord> implements CheckpointedFunction {
    private static final Logger LOG = LoggerFactory.getLogger(MqttSensorSource.class);
    private static final ObjectMapper mapper = new ObjectMapper();
    private static final int MAX_BUFFER_SIZE = 10000;
    private static final long DEDUP_CACHE_TTL_MS = 600000; // 10 minutes

    // Connection retry settings
    private static final int MAX_RECONNECT_ATTEMPTS = 10;
    private static final long INITIAL_RECONNECT_DELAY_MS = 1000;
    private static final long MAX_RECONNECT_DELAY_MS = 30000;
    private static final long CONNECTION_VALIDATION_INTERVAL_MS = 30000;
    private static final long LAST_MESSAGE_TIMEOUT_MS = 120000; // 2 minutes without messages = connection issue

    private final String brokerUrl;
    private final String topic;
    private final String assetId;
    private final List<String> sensorNames;
    private final String clientId;
    private final int qos;
    private final boolean cleanSession;
    private final int connectionTimeout;
    private final int keepAliveInterval;
    private final int maxInflight;
    private final String persistenceDir;

    private volatile boolean isRunning = true;
    private transient MqttAsyncClient mqttClient;
    private transient volatile boolean isConnected = false;
    private transient AtomicInteger reconnectAttempts = new AtomicInteger(0);
    private transient AtomicLong lastMessageReceivedTime = new AtomicLong(System.currentTimeMillis());
    private transient long lastConnectionValidationTime = 0;

    // Thread-safe buffer for incoming messages
    private transient BlockingQueue<BufferedMessage> messageBuffer;

    // Deduplication cache at source level
    private transient Map<String, Long> seenMessages; // messageHash -> lastSeenTime
    private transient long lastCleanupTime;

    // Checkpoint state
    private transient ListState<BufferedMessage> checkpointedMessages;
    private transient ListState<Long> lastProcessedMessageIdState;
    private transient volatile long messageIdCounter = 0L;

    public static class BufferedMessage implements Serializable {
        private static final long serialVersionUID = 1L;

        public long messageId;
        public String payload;
        public long receivedTimestamp;
        public String messageHash;
        public boolean processed;

        public BufferedMessage() {
        }

        public BufferedMessage(long messageId, String payload, long receivedTimestamp) {
            this.messageId = messageId;
            this.payload = payload;
            this.receivedTimestamp = receivedTimestamp;
            this.messageHash = generateHash(payload);
            this.processed = false;
        }

        private static String generateHash(String payload) {
            // Create deterministic hash from payload content
            return Integer.toHexString(payload.hashCode());
        }

        @Override
        public String toString() {
            return String.format("BufferedMessage{id=%d, hash=%s, processed=%s}",
                    messageId, messageHash.substring(0, Math.min(8, messageHash.length())), processed);
        }
    }

    public MqttSensorSource(String brokerUrl, String topic, String assetId, List<String> sensorNames,
            String clientId, int qos, boolean cleanSession, int connectionTimeout,
            int keepAliveInterval, int maxInflight, String persistenceDir) {
        this.brokerUrl = brokerUrl;
        this.topic = topic;
        this.assetId = assetId;
        this.sensorNames = sensorNames;
        this.clientId = clientId;
        this.qos = qos;
        this.cleanSession = cleanSession;
        this.connectionTimeout = connectionTimeout;
        this.keepAliveInterval = keepAliveInterval;
        this.maxInflight = maxInflight;
        this.persistenceDir = persistenceDir;
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        super.open(parameters);

        if (messageBuffer == null) {
            messageBuffer = new LinkedBlockingQueue<>(MAX_BUFFER_SIZE);
        }
        if (seenMessages == null) {
            seenMessages = new ConcurrentHashMap<>();
        }
        // Initialize other transient fields if null
        if (reconnectAttempts == null) {
            reconnectAttempts = new AtomicInteger(0);
        }
        if (lastMessageReceivedTime == null) {
            lastMessageReceivedTime = new AtomicLong(System.currentTimeMillis());
        }
        // lastCleanupTime is primitive long, so it defaults to 0, which is fine (will
        // trigger immediate cleanup check)

        LOG.info("=== MQTT SOURCE OPENED ===");
        LOG.info("Asset: {}, ClientID: {}, Broker: {}, Topic: {}",
                assetId, clientId, brokerUrl, topic);
        LOG.info("CleanSession: {}, KeepAlive: {}s, MaxInflight: {}",
                cleanSession, keepAliveInterval, maxInflight);
        LOG.info("Initial Sensors: {} (will be updated from broadcast)",
                sensorNames != null ? sensorNames.size() : "EMPTY");
    }

    @Override
    public void run(SourceContext<AssetRecord> ctx) throws Exception {
        LOG.info("Starting MQTT source for asset: {}", assetId);

        // Initial connection
        connectToMqtt();

        final Object checkpointLock = ctx.getCheckpointLock();

        // Main processing loop
        while (isRunning) {
            try {
                // Validate connection periodically
                long currentTime = System.currentTimeMillis();
                if (currentTime - lastConnectionValidationTime > CONNECTION_VALIDATION_INTERVAL_MS) {
                    validateConnection(currentTime);
                    lastConnectionValidationTime = currentTime;
                }

                BufferedMessage bufferedMsg = messageBuffer.poll(1000, TimeUnit.MILLISECONDS);

                if (bufferedMsg == null) {
                    // Check if we haven't received messages for too long
                    checkMessageTimeout(currentTime);
                    continue;
                }

                // Update last message time
                lastMessageReceivedTime.set(currentTime);

                synchronized (checkpointLock) {
                    // Double-check: Ensure not already processed
                    if (bufferedMsg.processed) {
                        LOG.debug("Skipping already processed message {}", bufferedMsg.messageId);
                        continue;
                    }

                    // Process the message
                    boolean processed = processMessage(bufferedMsg, ctx);

                    if (processed) {
                        bufferedMsg.processed = true;
                        messageIdCounter = Math.max(messageIdCounter, bufferedMsg.messageId);

                        LOG.trace("Processed message {} (buffer: {}, cache: {})",
                                bufferedMsg.messageId, messageBuffer.size(), seenMessages.size());
                    } else {
                        LOG.warn("Failed to process message {}", bufferedMsg.messageId);
                        // Re-queue for retry
                        messageBuffer.offer(bufferedMsg);
                    }
                }

            } catch (InterruptedException e) {
                if (isRunning) {
                    LOG.warn("Message processing interrupted");
                }
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                LOG.error("Error in processing loop", e);
                // Attempt to reconnect if connection is lost
                if (!isConnected && isRunning) {
                    attemptReconnect();
                }
            }
        }

        LOG.info("MQTT source run loop ended for asset: {}", assetId);
    }

    /**
     * Connect to MQTT broker with retry logic
     */
    private void connectToMqtt() throws Exception {
        LOG.info("Attempting to connect to MQTT broker: {}", brokerUrl);

        // Configure MQTT persistence
        MqttClientPersistence persistence = null;
        if (!cleanSession && persistenceDir != null) {
            try {
                // Fix for FileNotFoundException: Handle file:// prefix and ensure directory
                // exists
                String cleanPersistenceDir = persistenceDir;
                if (cleanPersistenceDir.startsWith("file:")) {
                    cleanPersistenceDir = cleanPersistenceDir.replace("file:", "");
                    // Remove leading slashes if absolute path on Windows (e.g., file:///C:/...)
                    if (System.getProperty("os.name").toLowerCase().contains("win")
                            && cleanPersistenceDir.matches("^/+[A-Za-z]:.*")) {
                        cleanPersistenceDir = cleanPersistenceDir.replaceAll("^/+(?=[A-Za-z]:)", "");
                    } else if (cleanPersistenceDir.startsWith("//")) {
                        cleanPersistenceDir = cleanPersistenceDir.substring(1); // Standard URI handling
                    }
                }

                Path path = Paths.get(cleanPersistenceDir);
                if (!Files.exists(path)) {
                    Files.createDirectories(path);
                    LOG.info("Created missing MQTT persistence directory: {}", path.toAbsolutePath());
                }

                // Use the CLEANED path for persistence
                persistence = new MqttDefaultFilePersistence(cleanPersistenceDir);
                LOG.info("MQTT persistence configured at: {}", cleanPersistenceDir);
            } catch (Exception e) {
                LOG.warn("Failed to configure MQTT persistence, using default", e);
            }
        }

        mqttClient = persistence != null
                ? new MqttAsyncClient(brokerUrl, clientId, persistence)
                : new MqttAsyncClient(brokerUrl, clientId);

        MqttConnectOptions options = new MqttConnectOptions();
        options.setAutomaticReconnect(true);
        options.setCleanSession(cleanSession);
        options.setConnectionTimeout(connectionTimeout);
        options.setKeepAliveInterval(keepAliveInterval);
        options.setMaxInflight(maxInflight);
        options.setMqttVersion(MqttConnectOptions.MQTT_VERSION_3_1_1);

        // Important: Set these properties to handle network issues
        options.setAutomaticReconnect(true);
        options.setMaxReconnectDelay(5000); // Max 5 seconds between reconnects

        // Set last will message
        String willMessage = String.format("{\"client\": \"%s\", \"asset\": \"%s\", \"status\": \"disconnected\"}",
                clientId, assetId);
        options.setWill(topic + "/status", willMessage.getBytes(), 1, true);

        mqttClient.setCallback(new MqttCallbackExtended() {
            @Override
            public void connectComplete(boolean reconnect, String serverURI) {
                isConnected = true;
                reconnectAttempts.set(0);
                lastMessageReceivedTime.set(System.currentTimeMillis());
                LOG.info("MQTT {} to {} successful", reconnect ? "reconnected" : "connected", serverURI);

                if (reconnect) {
                    // Resubscribe after reconnection
                    try {
                        mqttClient.subscribe(topic, qos).waitForCompletion(connectionTimeout * 1000L);
                        LOG.info("Resubscribed to topic: {}", topic);

                        // Send connection restored message
                        String connectedMsg = String.format(
                                "{\"client\": \"%s\", \"asset\": \"%s\", \"status\": \"reconnected\", \"timestamp\": %d}",
                                clientId, assetId, System.currentTimeMillis());
                        mqttClient.publish(topic + "/status", connectedMsg.getBytes(), 1, false);
                    } catch (MqttException e) {
                        LOG.error("Failed to resubscribe after reconnection", e);
                    }
                } else {
                    // Send initial connection message
                    try {
                        String connectedMsg = String.format(
                                "{\"client\": \"%s\", \"asset\": \"%s\", \"status\": \"connected\", \"timestamp\": %d}",
                                clientId, assetId, System.currentTimeMillis());
                        mqttClient.publish(topic + "/status", connectedMsg.getBytes(), 1, false);
                    } catch (MqttException e) {
                        LOG.warn("Failed to send connection status", e);
                    }
                }
            }

            @Override
            public void connectionLost(Throwable cause) {
                isConnected = false;
                LOG.warn("MQTT connection lost for asset: {}. Reason: {}", assetId,
                        cause != null ? cause.getMessage() : "Unknown", cause);

                // Only attempt reconnection if we're still running
                if (isRunning) {
                    // Attempt reconnection in background
                    Thread reconnectThread = new Thread(() -> {
                        try {
                            Thread.sleep(2000); // Wait 2 seconds before attempting reconnect
                            if (isRunning) {
                                attemptReconnect();
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            LOG.warn("Reconnection thread interrupted");
                        }
                    }, "mqtt-reconnect-thread-" + assetId);
                    reconnectThread.setDaemon(true);
                    reconnectThread.start();
                }
            }

            @Override
            public void messageArrived(String topic, MqttMessage message) {
                try {
                    lastMessageReceivedTime.set(System.currentTimeMillis());

                    String payload = new String(message.getPayload());
                    long currentTime = System.currentTimeMillis();

                    // Skip status messages (to avoid infinite loops)
                    if (topic.endsWith("/status") && payload.contains("\"status\"")) {
                        LOG.debug("Ignoring status message: {}", payload);
                        return;
                    }

                    // Generate hash for deduplication
                    String messageHash = Integer.toHexString(payload.hashCode());

                    // Check if we've seen this exact message recently
                    Long lastSeen = seenMessages.get(messageHash);
                    if (lastSeen != null && (currentTime - lastSeen) < DEDUP_CACHE_TTL_MS) {
                        LOG.debug("DUPLICATE MQTT MESSAGE DETECTED at source - hash: {}, age: {}ms",
                                messageHash.substring(0, 8), currentTime - lastSeen);
                        return; // Skip duplicate at source level
                    }

                    // Update seen messages cache
                    seenMessages.put(messageHash, currentTime);

                    // Periodic cleanup of old cache entries
                    if (currentTime - lastCleanupTime > 60000) { // Every minute
                        cleanupSeenMessages(currentTime);
                        lastCleanupTime = currentTime;
                    }

                    // Create buffered message with unique ID
                    long msgId;
                    synchronized (MqttSensorSource.this) {
                        msgId = ++messageIdCounter;
                    }

                    BufferedMessage bufferedMsg = new BufferedMessage(msgId, payload, currentTime);

                    boolean added = messageBuffer.offer(bufferedMsg, 5, TimeUnit.SECONDS);
                    if (added) {
                        LOG.trace("Buffered MQTT message {} (buffer: {}, cache: {})",
                                msgId, messageBuffer.size(), seenMessages.size());
                    } else {
                        LOG.error("CRITICAL: Message buffer full! Dropping message {}", msgId);
                    }

                } catch (Exception e) {
                    LOG.error("Error buffering MQTT message", e);
                }
            }

            @Override
            public void deliveryComplete(IMqttDeliveryToken token) {
                // Not used for source
            }
        });

        // Connect with retry logic
        int attempts = 0;
        while (attempts < MAX_RECONNECT_ATTEMPTS && !isConnected && isRunning) {
            try {
                IMqttToken connectToken = mqttClient.connect(options);
                connectToken.waitForCompletion(connectionTimeout * 1000L);

                IMqttToken subscribeToken = mqttClient.subscribe(topic, qos);
                subscribeToken.waitForCompletion(connectionTimeout * 1000L);

                isConnected = true;
                lastConnectionValidationTime = System.currentTimeMillis();
                lastMessageReceivedTime.set(System.currentTimeMillis());

                LOG.info("=== MQTT CONNECTED ===");
                LOG.info("Broker: {}, Topic: {}, QoS: {}", brokerUrl, topic, qos);
                LOG.info("Client ID: {}, Persistent: {}", clientId, !cleanSession);

                break;

            } catch (MqttException e) {
                attempts++;
                int errorCode = e.getReasonCode();
                String errorMsg = e.getMessage();

                LOG.error("Failed to connect/subscribe to MQTT (attempt {}/{}): Error {} - {}",
                        attempts, MAX_RECONNECT_ATTEMPTS, errorCode, errorMsg);

                if (attempts < MAX_RECONNECT_ATTEMPTS && isRunning) {
                    long delay = Math.min(
                            INITIAL_RECONNECT_DELAY_MS * (1L << (attempts - 1)), // Exponential backoff
                            MAX_RECONNECT_DELAY_MS);
                    LOG.info("Waiting {}ms before next connection attempt", delay);
                    Thread.sleep(delay);
                }
            }
        }

        if (!isConnected) {
            throw new RuntimeException(
                    "Failed to connect to MQTT broker after " + MAX_RECONNECT_ATTEMPTS + " attempts");
        }
    }

    /**
     * Attempt to reconnect to MQTT broker
     */
    private void attemptReconnect() {
        if (!isRunning) {
            LOG.debug("Not attempting reconnect because source is not running");
            return;
        }

        int attempt = reconnectAttempts.incrementAndGet();
        if (attempt > MAX_RECONNECT_ATTEMPTS) {
            LOG.error("Max reconnection attempts ({}) reached. Giving up.", MAX_RECONNECT_ATTEMPTS);
            return;
        }

        try {
            long delay = Math.min(
                    INITIAL_RECONNECT_DELAY_MS * (1L << (attempt - 1)), // Exponential backoff
                    MAX_RECONNECT_DELAY_MS);

            LOG.info("Reconnection attempt {}/{}, waiting {}ms",
                    attempt, MAX_RECONNECT_ATTEMPTS, delay);

            Thread.sleep(delay);

            if (mqttClient != null && isRunning) {
                // Check if client is already connecting
                try {
                    if (!mqttClient.isConnected()) {
                        mqttClient.reconnect();
                    } else {
                        LOG.info("MQTT client is already connected, no need to reconnect");
                        isConnected = true;
                        reconnectAttempts.set(0);
                    }
                } catch (MqttException e) {
                    // Check if client is already connecting (error code 32110)
                    if (e.getReasonCode() == 32110) {
                        LOG.warn("MQTT client is already connecting, will try again later");
                    } else {
                        throw e;
                    }
                }
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.warn("Reconnection thread interrupted");
        } catch (Exception e) {
            LOG.error("Reconnection attempt {} failed: {}", attempt, e.getMessage());
        }
    }

    /**
     * Validate MQTT connection is still active
     */
    private void validateConnection(long currentTime) {
        if (mqttClient == null) {
            LOG.warn("MQTT client is null, cannot validate connection");
            return;
        }

        try {
            boolean clientConnected = mqttClient.isConnected();

            if (!clientConnected) {
                LOG.warn("MQTT client reports not connected, attempting to reconnect");
                isConnected = false;
                if (isRunning) {
                    attemptReconnect();
                }
                return;
            }

            // Check if we're receiving messages
            long timeSinceLastMessage = currentTime - lastMessageReceivedTime.get();
            if (timeSinceLastMessage > LAST_MESSAGE_TIMEOUT_MS) {
                LOG.warn("No messages received for {}ms. Connection might be stale. Last message time: {}",
                        timeSinceLastMessage, lastMessageReceivedTime.get());

                // Try to send a test message to validate connection
                try {
                    String testMsg = String.format("{\"type\": \"ping\", \"client\": \"%s\", \"timestamp\": %d}",
                            clientId, currentTime);
                    mqttClient.publish(topic + "/ping", testMsg.getBytes(), 0, false);
                    LOG.debug("Sent ping message to validate connection");
                } catch (Exception e) {
                    LOG.warn("Failed to send ping message, connection might be dead: {}", e.getMessage());
                    isConnected = false;
                    if (isRunning) {
                        attemptReconnect();
                    }
                }
            } else {
                LOG.debug("Connection validation successful. Last message: {}ms ago",
                        timeSinceLastMessage);
            }

        } catch (Exception e) {
            LOG.warn("MQTT connection validation failed: {}", e.getMessage());
            isConnected = false;
        }
    }

    /**
     * Check if we've timed out waiting for messages
     */
    private void checkMessageTimeout(long currentTime) {
        long timeSinceLastMessage = currentTime - lastMessageReceivedTime.get();
        if (timeSinceLastMessage > LAST_MESSAGE_TIMEOUT_MS && isConnected) {
            LOG.warn("No messages received for {}ms. Expected keep-alive interval: {}ms",
                    timeSinceLastMessage, keepAliveInterval * 1000);

            // If we should have received at least one message based on keep-alive
            if (timeSinceLastMessage > keepAliveInterval * 1000 * 2) {
                LOG.warn("Connection appears stale. Last message: {}ms ago", timeSinceLastMessage);
                isConnected = false;
                if (isRunning) {
                    attemptReconnect();
                }
            }
        }
    }

    /**
     * Cleanup old entries from deduplication cache
     */
    private void cleanupSeenMessages(long currentTime) {
        int beforeSize = seenMessages.size();
        seenMessages.entrySet().removeIf(entry -> (currentTime - entry.getValue()) > DEDUP_CACHE_TTL_MS);
        int afterSize = seenMessages.size();

        if (beforeSize != afterSize) {
            LOG.debug("Cleaned up dedup cache: {} -> {} entries", beforeSize, afterSize);
        }
    }

    /**
     * Process a single buffered message and emit records
     */
    private boolean processMessage(BufferedMessage bufferedMsg, SourceContext<AssetRecord> ctx) {
        try {
            JsonNode root = mapper.readTree(bufferedMsg.payload);
            String timestamp = extractTimestamp(root);
            Map<String, String> sensorReadings = extractSensorData(root, assetId);

            // If no sensors configured yet, skip processing
            if (sensorNames == null || sensorNames.isEmpty()) {
                LOG.debug("No sensors configured yet, skipping message {}", bufferedMsg.messageId);
                return false;
            }

            boolean hasValidData = false;
            for (String sensor : sensorNames) {
                if (sensorReadings.containsKey(sensor)) {
                    Map<String, String> sensorData = new HashMap<>();
                    sensorData.put("value", sensorReadings.get(sensor));
                    sensorData.put("timestamp", timestamp);

                    AssetRecord record = new AssetRecord(
                            assetId,
                            sensor,
                            timestamp,
                            sensorData);

                    ctx.collectWithTimestamp(record, bufferedMsg.receivedTimestamp);
                    hasValidData = true;

                    LOG.trace("Emitted: asset={}, sensor={}, timestamp={}",
                            assetId, sensor, timestamp);
                }
            }

            if (!hasValidData) {
                LOG.debug("No valid sensor data in message {} for configured sensors", bufferedMsg.messageId);
            }

            return hasValidData;

        } catch (Exception e) {
            LOG.error("Error processing message {}", bufferedMsg.messageId, e);
            return false;
        }
    }

    @Override
    public void cancel() {
        LOG.info("Cancelling MQTT source for asset: {}", assetId);

        // Set running flag first to stop all threads
        isRunning = false;
        isConnected = false;

        // Stop any reconnection attempts
        reconnectAttempts.set(MAX_RECONNECT_ATTEMPTS + 1);

        // Clear buffers to free memory
        if (messageBuffer != null) {
            messageBuffer.clear();
        }
        if (seenMessages != null) {
            seenMessages.clear();
        }

        // Use a separate thread to close MQTT client to avoid blocking
        Thread closerThread = new Thread(() -> {
            try {
                if (mqttClient != null) {
                    // First try graceful disconnect
                    try {
                        if (mqttClient.isConnected()) {
                            LOG.info("Disconnecting MQTT client for asset: {}", assetId);
                            mqttClient.disconnect(500); // Short timeout
                        }
                    } catch (Exception e) {
                        LOG.debug("Disconnect failed, will force close: {}", e.getMessage());
                    }

                    // Wait a bit for disconnect to complete
                    Thread.sleep(100);

                    // Force close with exception handling
                    try {
                        LOG.info("Closing MQTT client for asset: {}", assetId);
                        mqttClient.close(true); // Force close
                        LOG.info("MQTT client closed successfully for asset: {}", assetId);
                    } catch (MqttException e) {
                        // Check if client is connecting (error code 32110)
                        if (e.getReasonCode() == 32110) {
                            LOG.warn("MQTT client is connecting, waiting then forcing close...");
                            Thread.sleep(1000);
                            try {
                                mqttClient.close(true);
                                LOG.info("MQTT client force-closed successfully after wait");
                            } catch (Exception e2) {
                                LOG.warn("Force close after wait failed: {}", e2.getMessage());
                            }
                        } else {
                            LOG.warn("Could not close MQTT client: {}", e.getMessage());
                        }
                    } catch (Exception e) {
                        LOG.warn("Error closing MQTT client: {}", e.getMessage());
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                LOG.warn("MQTT client closer thread interrupted");
            } catch (Exception e) {
                LOG.error("Error in MQTT client shutdown thread", e);
            }
        }, "mqtt-client-closer-" + assetId);

        closerThread.setDaemon(true);
        closerThread.start();

        // Wait for close to complete (with timeout)
        try {
            closerThread.join(3000); // Wait up to 3 seconds
            if (closerThread.isAlive()) {
                LOG.warn("MQTT client close thread is taking too long, abandoning...");
                closerThread.interrupt();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            closerThread.interrupt();
        }

        LOG.info("MQTT source cancellation completed for asset: {}", assetId);
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        long checkpointId = context.getCheckpointId();

        LOG.info("=== CHECKPOINT {} === Connected: {}, Buffer: {}, Cache: {}",
                checkpointId, isConnected, messageBuffer.size(), seenMessages.size());

        checkpointedMessages.clear();
        lastProcessedMessageIdState.clear();

        int savedCount = 0;
        for (BufferedMessage msg : messageBuffer) {
            if (!msg.processed) {
                checkpointedMessages.add(msg);
                savedCount++;
            }
        }

        lastProcessedMessageIdState.add(messageIdCounter);

        LOG.info("=== CHECKPOINT {} SAVED === Messages: {}, LastId: {}",
                checkpointId, savedCount, messageIdCounter);
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        // Initialize transient fields if they are null (Flink deserialization leaves
        // them null)
        if (messageBuffer == null) {
            messageBuffer = new LinkedBlockingQueue<>(MAX_BUFFER_SIZE);
        }
        if (seenMessages == null) {
            seenMessages = new ConcurrentHashMap<>();
        }
        if (reconnectAttempts == null) {
            reconnectAttempts = new AtomicInteger(0);
        }
        if (lastMessageReceivedTime == null) {
            lastMessageReceivedTime = new AtomicLong(System.currentTimeMillis());
        }

        ListStateDescriptor<BufferedMessage> messagesDescriptor = new ListStateDescriptor<>(
                "mqtt-buffered-messages",
                TypeInformation.of(BufferedMessage.class));
        checkpointedMessages = context.getOperatorStateStore().getListState(messagesDescriptor);

        ListStateDescriptor<Long> lastIdDescriptor = new ListStateDescriptor<>(
                "mqtt-last-processed-id",
                TypeInformation.of(Long.class));
        lastProcessedMessageIdState = context.getOperatorStateStore().getListState(lastIdDescriptor);

        if (context.isRestored()) {
            LOG.info("=== RESTORING STATE ===");

            int restoredCount = 0;
            for (BufferedMessage msg : checkpointedMessages.get()) {
                messageBuffer.offer(msg);
                // Re-populate dedup cache
                seenMessages.put(msg.messageHash, msg.receivedTimestamp);
                restoredCount++;
                messageIdCounter = Math.max(messageIdCounter, msg.messageId);
            }

            Iterator<Long> lastIdIterator = lastProcessedMessageIdState.get().iterator();
            if (lastIdIterator.hasNext()) {
                Long lastId = lastIdIterator.next();
                if (lastId != null) {
                    messageIdCounter = Math.max(messageIdCounter, lastId);
                }
            }

            LOG.info("=== STATE RESTORED === Messages: {}, LastId: {}, Cache: {}",
                    restoredCount, messageIdCounter, seenMessages.size());
        } else {
            LOG.info("=== NO STATE TO RESTORE ===");
        }
    }

    // ========== HELPER METHODS ==========

    private String extractTimestamp(JsonNode root) {
        String[] timestampPaths = { "timestamp", "ts", "time", "Timestamp", "date_time" };
        for (String path : timestampPaths) {
            if (root.has(path) && root.get(path).isTextual()) {
                return root.get(path).asText();
            }
        }
        LOG.warn("No timestamp found, using current time");
        return Instant.now().toString();
    }

    private Map<String, String> extractSensorData(JsonNode root, String assetId) {
        Map<String, String> sensorData = new HashMap<>();
        JsonNode dataNode = findDataNode(root, assetId);

        if (dataNode != null && dataNode.isObject()) {
            dataNode.fields().forEachRemaining(entry -> {
                if (entry.getValue().isValueNode()) {
                    sensorData.put(entry.getKey(), entry.getValue().asText());
                }
            });
        }
        return sensorData;
    }

    private JsonNode findDataNode(JsonNode root, String assetId) {
        if (root.has("data") && root.get("data").isObject()) {
            JsonNode data = root.get("data");
            if (data.has(assetId)) {
                return data.get(assetId);
            }
            return data;
        }
        if (root.has("sensors") && root.get("sensors").isObject()) {
            return root.get("sensors");
        }
        if (root.has(assetId) && root.get(assetId).isObject()) {
            return root.get(assetId);
        }

        boolean hasSensorData = false;
        Iterator<String> fieldNames = root.fieldNames();
        while (fieldNames.hasNext()) {
            String field = fieldNames.next();
            if (!field.equals("timestamp") && !field.equals("ts") && !field.equals("time") &&
                    !field.equals("Timestamp") && !field.equals("deviceId") &&
                    !field.equals("turbine_id") && !field.equals("date_time")) {
                hasSensorData = true;
                break;
            }
        }

        if (hasSensorData) {
            return root;
        }

        return null;
    }
}
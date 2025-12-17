//working final

package com.eminds.processors;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import com.eminds.data.AssetRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;

public class DeduplicationFunction extends KeyedProcessFunction<String, AssetRecord, AssetRecord> {
    private static final Logger LOG = LoggerFactory.getLogger(DeduplicationFunction.class);

    private final long deduplicationWindowMs;

    // Keyed state: Maps sensor_type -> Map<timestamp -> MessageInfo>
    private transient MapState<String, Map<String, MessageInfo>> sensorTimestampState;
    private transient ValueState<Long> lastCleanupTime;
    private transient ValueState<ProcessingStats> statsState;

    public static class MessageInfo implements Serializable {
        private static final long serialVersionUID = 1L;

        public String messageHash;
        public String value;
        public long firstSeenTime;
        public long lastSeenTime;
        public int duplicateCount;

        public MessageInfo() {}

        public MessageInfo(String messageHash, String value, long timestamp) {
            this.messageHash = messageHash;
            this.value = value;
            this.firstSeenTime = timestamp;
            this.lastSeenTime = timestamp;
            this.duplicateCount = 0;
        }

        @Override
        public String toString() {
            return String.format("MessageInfo{hash=%s, value=%s, firstSeen=%d, duplicates=%d}",
                    messageHash != null ? messageHash.substring(0, Math.min(8, messageHash.length())) : "null",
                    value, firstSeenTime, duplicateCount);
        }
    }

    public static class ProcessingStats implements Serializable {
        private static final long serialVersionUID = 1L;

        public long totalProcessed;
        public long totalDuplicates;
        public long lastCheckpointTime;

        public ProcessingStats() {
            this.totalProcessed = 0;
            this.totalDuplicates = 0;
            this.lastCheckpointTime = 0;
        }
    }

    public DeduplicationFunction(long deduplicationWindowMs) {
        this.deduplicationWindowMs = deduplicationWindowMs;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        // Initialize MapState for sensor->timestamp->messageInfo tracking
        MapStateDescriptor<String, Map<String, MessageInfo>> sensorDescriptor =
                new MapStateDescriptor<>(
                        "sensor-timestamp-state",
                        TypeInformation.of(String.class),
                        TypeInformation.of(new TypeHint<Map<String, MessageInfo>>() {})
                );
        sensorTimestampState = getRuntimeContext().getMapState(sensorDescriptor);

        // Initialize cleanup time state
        ValueStateDescriptor<Long> cleanupDescriptor = new ValueStateDescriptor<>(
                "last-cleanup-time",
                TypeInformation.of(Long.class)
        );
        lastCleanupTime = getRuntimeContext().getState(cleanupDescriptor);

        // Initialize statistics state
        ValueStateDescriptor<ProcessingStats> statsDescriptor = new ValueStateDescriptor<>(
                "processing-stats",
                TypeInformation.of(ProcessingStats.class)
        );
        statsState = getRuntimeContext().getState(statsDescriptor);

        LOG.info("DeduplicationFunction initialized - Key: {}, Window: {}ms",
                getRuntimeContext().getIndexOfThisSubtask(), deduplicationWindowMs);
    }

    @Override
    public void processElement(
            AssetRecord record,
            Context ctx,
            Collector<AssetRecord> out) throws Exception {

        String sensorType = record.sensor_type;
        String timestamp = record.timestamp;
        String value = record.sensor_data != null ? record.sensor_data.get("value") : null;

        if (sensorType == null || timestamp == null || value == null) {
            LOG.warn("Skipping record with missing critical fields: {}", record);
            return;
        }

        long currentProcessingTime = ctx.timerService().currentProcessingTime();
        long recordTimestamp = parseTimestampToMillis(timestamp);
        String messageHash = generateMessageHash(record);

        // Get or initialize statistics
        ProcessingStats stats = statsState.value();
        if (stats == null) {
            stats = new ProcessingStats();
        }

        // Get existing timestamp map for this sensor type
        Map<String, MessageInfo> timestampMap = sensorTimestampState.get(sensorType);
        if (timestampMap == null) {
            timestampMap = new HashMap<>();
        }

        // Check if we've seen this exact timestamp for this sensor
        MessageInfo existingInfo = timestampMap.get(timestamp);

        if (existingInfo != null) {
            // Check if it's the same message (same hash and value)
            if (Objects.equals(existingInfo.messageHash, messageHash) &&
                    Objects.equals(existingInfo.value, value)) {

                // This is a duplicate
                existingInfo.duplicateCount++;
                existingInfo.lastSeenTime = currentProcessingTime;
                timestampMap.put(timestamp, existingInfo);
                sensorTimestampState.put(sensorType, timestampMap);

                stats.totalDuplicates++;
                statsState.update(stats);

                LOG.debug("DUPLICATE DETECTED - Asset: {}, Sensor: {}, Timestamp: {}, Value: {}, " +
                                "DuplicateCount: {}",
                        record.asset_id, sensorType, timestamp, value,
                        existingInfo.duplicateCount);
                return; // Skip this duplicate
            } else {
                // Same timestamp but different value - this is suspicious but we'll allow it
                LOG.warn("SAME TIMESTAMP DIFFERENT VALUE - Asset: {}, Sensor: {}, Timestamp: {}, " +
                                "OldValue: {}, NewValue: {}",
                        record.asset_id, sensorType, timestamp, existingInfo.value, value);
            }
        }

        // This is a new message - process it
        MessageInfo newInfo = new MessageInfo(messageHash, value, currentProcessingTime);
        timestampMap.put(timestamp, newInfo);
        sensorTimestampState.put(sensorType, timestampMap);

        stats.totalProcessed++;
        statsState.update(stats);

        out.collect(record);

        LOG.debug("PROCESSED NEW MESSAGE - Asset: {}, Sensor: {}, Timestamp: {}, Value: {}, " +
                        "TotalProcessed: {}, TotalDuplicates: {}",
                record.asset_id, sensorType, timestamp, value,
                stats.totalProcessed, stats.totalDuplicates);

        // Schedule cleanup timer
        Long lastCleanup = lastCleanupTime.value();
        if (lastCleanup == null || currentProcessingTime - lastCleanup > deduplicationWindowMs) {
            long cleanupTime = currentProcessingTime + deduplicationWindowMs;
            ctx.timerService().registerProcessingTimeTimer(cleanupTime);
        }
    }

    @Override
    public void onTimer(
            long timestamp,
            OnTimerContext ctx,
            Collector<AssetRecord> out) throws Exception {

        long currentTime = ctx.timerService().currentProcessingTime();
        long cutoffTime = currentTime - deduplicationWindowMs;

        int totalRemoved = 0;
        int totalSensors = 0;

        // Clean up old entries for all sensors
        Iterator<Map.Entry<String, Map<String, MessageInfo>>> sensorIterator =
                sensorTimestampState.entries().iterator();

        while (sensorIterator.hasNext()) {
            Map.Entry<String, Map<String, MessageInfo>> sensorEntry = sensorIterator.next();
            String sensorType = sensorEntry.getKey();
            Map<String, MessageInfo> timestampMap = sensorEntry.getValue();

            // Remove old timestamps for this sensor
            Iterator<Map.Entry<String, MessageInfo>> timestampIterator =
                    timestampMap.entrySet().iterator();

            int removedForSensor = 0;
            while (timestampIterator.hasNext()) {
                Map.Entry<String, MessageInfo> entry = timestampIterator.next();
                MessageInfo info = entry.getValue();

                if (info.lastSeenTime < cutoffTime) {
                    timestampIterator.remove();
                    removedForSensor++;
                    totalRemoved++;
                }
            }

            if (timestampMap.isEmpty()) {
                // Remove the entire sensor entry if no timestamps left
                sensorIterator.remove();
            } else {
                // Update the sensor's timestamp map
                sensorTimestampState.put(sensorType, timestampMap);
            }

            if (removedForSensor > 0) {
                LOG.debug("Cleaned up {} old entries for sensor: {}", removedForSensor, sensorType);
            }
            totalSensors++;
        }

        lastCleanupTime.update(currentTime);

        if (totalRemoved > 0) {
            ProcessingStats stats = statsState.value();
            LOG.info("CLEANUP COMPLETED - Key: {}, RemovedEntries: {}, SensorsProcessed: {}, " +
                            "TotalProcessed: {}, TotalDuplicates: {}",
                    ctx.getCurrentKey(), totalRemoved, totalSensors,
                    stats != null ? stats.totalProcessed : 0,
                    stats != null ? stats.totalDuplicates : 0);
        }
    }

    private String generateMessageHash(AssetRecord record) {
        try {
            StringBuilder content = new StringBuilder();
            content.append(record.asset_id).append("|");
            content.append(record.sensor_type).append("|");
            content.append(record.timestamp).append("|");

            if (record.sensor_data != null) {
                // Sort keys for consistent hashing
                record.sensor_data.entrySet().stream()
                        .sorted(Map.Entry.comparingByKey())
                        .forEach(e -> content.append(e.getKey()).append("=")
                                .append(e.getValue()).append("|"));
            }

            return Integer.toHexString(content.toString().hashCode());
        } catch (Exception e) {
            LOG.warn("Failed to generate message hash, using fallback", e);
            return record.asset_id + "-" + record.sensor_type + "-" + record.timestamp;
        }
    }

    private long parseTimestampToMillis(String timestampStr) {
        if (timestampStr == null || timestampStr.isEmpty()) {
            return System.currentTimeMillis();
        }

        try {
            return Instant.parse(timestampStr).toEpochMilli();
        } catch (Exception e1) {
            try {
                LocalDateTime ldt = LocalDateTime.parse(timestampStr,
                        DateTimeFormatter.ofPattern("M/d/yyyy H:mm"));
                return ldt.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
            } catch (Exception e2) {
                try {
                    LocalDateTime ldt = LocalDateTime.parse(timestampStr,
                            DateTimeFormatter.ofPattern("M/d/yyyy H:mm:ss"));
                    return ldt.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
                } catch (Exception e3) {
                    LOG.warn("Could not parse timestamp '{}', using current time", timestampStr);
                    return System.currentTimeMillis();
                }
            }
        }
    }
}


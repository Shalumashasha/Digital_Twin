//working final

package com.eminds.sources;

import com.eminds.config.FlinkInfluxDBConfig;
import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.QueryApi;
import com.influxdb.query.FluxTable;
import com.influxdb.query.FluxRecord;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.TimeUnit;

public class InfluxDBPollingSource extends RichParallelSourceFunction<String> {
    private static final long serialVersionUID = 2L;
    private volatile boolean running = true;

    private final FlinkInfluxDBConfig config;
    private transient Logger log;
    private transient InfluxDBClient influxDBClient;
    private transient QueryApi queryApi;
    private transient DateTimeFormatter csvTimestampFormatter;

    public InfluxDBPollingSource(FlinkInfluxDBConfig config) {
        this.config = config;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        log = LoggerFactory.getLogger(InfluxDBPollingSource.class);

        // Initialize InfluxDB connection
        log.info("Connecting to InfluxDB...");
        log.info("   URL: {}", config.getInfluxUrl());
        log.info("   Bucket: {}", config.getInfluxBucket());
        log.info("   Asset: {}/{}", config.getAssetId(), config.getSubAssetId());

        // Increase timeout for large data queries
        com.influxdb.client.InfluxDBClientOptions options = com.influxdb.client.InfluxDBClientOptions.builder()
                .url(config.getInfluxUrl())
                .authenticateToken(config.getInfluxToken().toCharArray())
                .org(config.getInfluxOrg())
                .bucket(config.getInfluxBucket())
                .okHttpClient(new okhttp3.OkHttpClient.Builder()
                        .readTimeout(3, TimeUnit.MINUTES)
                        .writeTimeout(3, TimeUnit.MINUTES)
                        .connectTimeout(1, TimeUnit.MINUTES))
                .build();

        influxDBClient = InfluxDBClientFactory.create(options);

        queryApi = influxDBClient.getQueryApi();
        csvTimestampFormatter = DateTimeFormatter.ofPattern("M/d/yyyy H:mm")
                .withZone(ZoneId.systemDefault());

        log.info("InfluxDB polling source initialized");
        log.info("   Initial poll interval: {} minutes", config.getPollIntervalMinutes());
        log.info("   Initial monitored fields: {}", config.getMonitoredFields().size());
        log.info("   Initial data range: {} days", config.getDataRangeDays());
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        log.info("Starting periodic polling with interval: {} minutes", config.getPollIntervalMinutes());

        int pollCount = 0;

        while (running) {
            try {
                pollCount++;
                long pollStartTime = System.currentTimeMillis();

                if (config.isLoggingEnabled()) {
                    log.info("--------------------------------------------------");
                    log.info("Poll #{} started", pollCount);
                    log.info("   Configuration:");
                    log.info("     - Monitored fields: {} items", config.getMonitoredFields().size());
                    log.info("     - Poll interval: {} minutes", config.getPollIntervalMinutes());
                    log.info("     - Data range: {} days", config.getDataRangeDays());
                    log.info("--------------------------------------------------");
                }

                String query = buildQuery();
                if (config.isDebugMode()) {
                    log.debug("Generated Flux query:\n{}", query);
                }

                List<FluxTable> results = queryApi.query(query);

                if (!results.isEmpty()) {
                    if (config.isLoggingEnabled()) {
                        log.info("Received {} table(s) from InfluxDB", results.size());
                    }

                    // Check if the data covers the required range
                    if (isDataRangeSatisfied(results)) {
                        String csvOutput = processResultsToCSV(results);

                        if (!csvOutput.trim().isEmpty()) {
                            synchronized (ctx.getCheckpointLock()) {
                                ctx.collect(csvOutput);
                            }

                            int recordCount = csvOutput.split("\n").length - 1;
                            long pollDuration = System.currentTimeMillis() - pollStartTime;

                            if (config.isLoggingEnabled()) {
                                log.info("Poll #{} complete - Records: {} - Duration: {} ms",
                                        pollCount, recordCount, pollDuration);
                                log.info("Next poll in {} minutes", config.getPollIntervalMinutes());
                            }
                        } else {
                            log.warn("Poll #{} returned empty CSV", pollCount);
                        }
                    } else {
                        log.warn("Poll #{} skipped - Data range not fully satisfied (waiting for {} days of history)",
                                pollCount, config.getDataRangeDays());
                    }
                } else {
                    log.warn("Poll #{} returned no data from InfluxDB", pollCount);
                }

                // Sleep for the poll interval
                Thread.sleep(TimeUnit.MINUTES.toMillis(config.getPollIntervalMinutes()));

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Error in polling: {}", e.getMessage(), e);
                Thread.sleep(TimeUnit.MINUTES.toMillis(1)); // Wait 1 minute on error
            }
        }
    }

    private String buildQuery() {
        // Filter out special fields that don't exist as sensor_type in InfluxDB
        List<String> sensorTypes = new ArrayList<>();
        for (String field : config.getMonitoredFields()) {
            if (!"date_time".equals(field) && !"turbine_id".equals(field)) {
                sensorTypes.add(field);
            }
        }

        if (sensorTypes.isEmpty()) {
            throw new IllegalArgumentException("No valid sensor types to query");
        }

        String sensorTypeFilter = sensorTypes.stream()
                .map(s -> String.format("r[\"sensor_type\"] == \"%s\"", s))
                .collect(java.util.stream.Collectors.joining(" or "));

        return String.format(
                "from(bucket: \"%s\") " +
                        "|> range(start: -%dd) " +
                        "|> filter(fn: (r) => r[\"_measurement\"] == \"%s\") " +
                        "|> filter(fn: (r) => r[\"asset_id\"] == \"%s\") " +
                        "|> filter(fn: (r) => r[\"sub_asset_id\"] == \"%s\") " +
                        "|> filter(fn: (r) => %s) " +
                        "|> sort(columns: [\"source_timestamp\", \"sensor_type\"])",
                config.getInfluxBucket(),
                config.getDataRangeDays(),
                config.getMeasurementId(),
                config.getAssetId(),
                config.getSubAssetId(),
                sensorTypeFilter);
    }

    private String processResultsToCSV(List<FluxTable> results) {
        if (results.isEmpty())
            return "";

        Map<Instant, String> timeToSourceTimestamp = new HashMap<>();
        Map<String, Map<String, Object>> timestampData = new LinkedHashMap<>();

        Instant processingTime = Instant.now();
        int totalRecords = 0;
        Set<String> foundSensorTypes = new HashSet<>();

        if (config.isLoggingEnabled() && config.isDebugMode()) {
            log.debug("Processing InfluxDB results...");
        }

        // First pass: Extract source_timestamp mappings
        for (FluxTable table : results) {
            for (FluxRecord record : table.getRecords()) {
                String field = getRecordValue(record, "_field");
                if ("source_timestamp".equals(field)) {
                    Instant time = record.getTime();
                    Object value = record.getValue();
                    if (time != null && value != null) {
                        timeToSourceTimestamp.put(time, value.toString());
                    }
                }
            }
        }

        if (config.isDebugMode()) {
            log.debug("   Found {} source_timestamp mappings", timeToSourceTimestamp.size());
        }

        // Second pass: Group sensor values by source_timestamp
        for (FluxTable table : results) {
            for (FluxRecord record : table.getRecords()) {
                totalRecords++;

                String sensorType = getRecordValue(record, "sensor_type");
                String field = getRecordValue(record, "_field");
                Object value = record.getValue();
                Instant time = record.getTime();

                if ("source_timestamp".equals(field))
                    continue;
                if (sensorType == null || time == null)
                    continue;

                String sourceTimestamp = timeToSourceTimestamp.get(time);
                if (sourceTimestamp == null) {
                    sourceTimestamp = findNearestSourceTimestamp(timeToSourceTimestamp, time);
                }
                if (sourceTimestamp == null)
                    continue;

                foundSensorTypes.add(sensorType);

                Map<String, Object> sensorRow = timestampData.computeIfAbsent(
                        sourceTimestamp, k -> new LinkedHashMap<>());

                if ("date_time".equals(sensorType)) {
                    sensorRow.put(sensorType, sourceTimestamp);
                } else if ("value".equals(field)) {
                    sensorRow.put(sensorType, value);
                } else if ("value_string".equals(field) && !sensorRow.containsKey(sensorType)) {
                    sensorRow.put(sensorType, value);
                }
            }
        }

        if (timestampData.isEmpty()) {
            log.warn("No data could be extracted from {} records", totalRecords);
            return "";
        }

        if (config.isDebugMode()) {
            log.debug("   Total InfluxDB records: {}", totalRecords);
            log.debug("   Unique source timestamps: {}", timestampData.size());
            log.debug("   Found sensor types: {}", foundSensorTypes.size());
        }

        // Build CSV
        StringBuilder csv = new StringBuilder();

        // Header row
        List<String> headers = new ArrayList<>();
        headers.add("timestamp");
        headers.add("project_id");
        headers.add("asset_id");
        headers.add("sub_asset_id");
        headers.addAll(config.getMonitoredFields());
        csv.append(String.join(",", headers)).append("\n");

        // Data rows
        int rowCount = 0;
        for (Map.Entry<String, Map<String, Object>> entry : timestampData.entrySet()) {
            String sourceTimestamp = entry.getKey();
            Map<String, Object> sensorValues = entry.getValue();

            if (sensorValues.isEmpty())
                continue;
            rowCount++;

            csv.append(csvTimestampFormatter.format(processingTime)).append(",");
            csv.append(config.getProjectId()).append(",");
            csv.append(config.getAssetId()).append(",");
            csv.append(config.getSubAssetId());

            for (String sensorField : config.getMonitoredFields()) {
                csv.append(",");
                if ("turbine_id".equals(sensorField)) {
                    csv.append(config.getAssetId());
                } else if ("date_time".equals(sensorField)) {
                    csv.append(sourceTimestamp);
                } else {
                    Object value = sensorValues.get(sensorField);
                    if (value != null) {
                        csv.append(formatValue(value, sensorField));
                    }
                }
            }
            csv.append("\n");
        }

        if (config.isLoggingEnabled()) {
            log.info("Generated CSV with {} rows from {} timestamps", rowCount, timestampData.size());
        }

        return csv.toString();
    }

    private String findNearestSourceTimestamp(Map<Instant, String> timeToSourceTimestamp, Instant targetTime) {
        long targetEpochMilli = targetTime.toEpochMilli();
        long tolerance = 2000;

        String nearest = null;
        long minDiff = Long.MAX_VALUE;

        for (Map.Entry<Instant, String> entry : timeToSourceTimestamp.entrySet()) {
            long diff = Math.abs(entry.getKey().toEpochMilli() - targetEpochMilli);
            if (diff < minDiff && diff <= tolerance) {
                minDiff = diff;
                nearest = entry.getValue();
            }
        }
        return nearest;
    }

    private String formatValue(Object value, String sensorType) {
        if (value == null)
            return "";
        String valueStr = value.toString();
        if (valueStr.contains(",") || valueStr.contains("\"") || valueStr.contains("\n")) {
            valueStr = "\"" + valueStr.replace("\"", "\"\"") + "\"";
        }
        return valueStr;
    }

    private String getRecordValue(FluxRecord record, String key) {
        Object value = record.getValueByKey(key);
        return value != null ? value.toString() : null;
    }

    private boolean isDataRangeSatisfied(List<FluxTable> results) {
        if (results == null || results.isEmpty()) {
            return false;
        }

        Instant oldestTimestamp = null;
        Instant newestTimestamp = null;

        for (FluxTable table : results) {
            for (FluxRecord record : table.getRecords()) {
                Instant time = record.getTime();
                if (time != null) {
                    if (oldestTimestamp == null || time.isBefore(oldestTimestamp)) {
                        oldestTimestamp = time;
                    }
                    if (newestTimestamp == null || time.isAfter(newestTimestamp)) {
                        newestTimestamp = time;
                    }
                }
            }
        }

        if (oldestTimestamp == null) {
            log.warn("Could not determine oldest timestamp from results");
            return false;
        }

        long requiredDays = config.getDataRangeDays();
        // Calculate the threshold time: Now - RequiredDays
        // We add a small tolerance/buffer (e.g., 30 minutes) to account for slight
        // delays or gaps at the very edge.
        Instant now = Instant.now();
        Instant cutoffTime = now.minus(requiredDays, ChronoUnit.DAYS).plus(30, ChronoUnit.MINUTES);

        boolean satisfied = oldestTimestamp.isBefore(cutoffTime) || oldestTimestamp.equals(cutoffTime);

        long actualDurationDays = 0;
        if (oldestTimestamp != null && newestTimestamp != null) {
            actualDurationDays = ChronoUnit.DAYS.between(oldestTimestamp, newestTimestamp);
        }

        if (config.isLoggingEnabled()) {
            if (satisfied) {
                log.info("Data range satisfied. Range found: [{} to {}] (approx {} days). Required start before: {}",
                        oldestTimestamp, newestTimestamp, actualDurationDays, cutoffTime);
            } else {
                log.info(
                        "Data range NOT satisfied. Range found: [{} to {}] (approx {} days). Required start before: {} (waiting for {} days of history)",
                        oldestTimestamp, newestTimestamp, actualDurationDays, cutoffTime, requiredDays);
            }
        }

        return satisfied;
    }

    @Override
    public void cancel() {
        running = false;

        if (influxDBClient != null) {
            influxDBClient.close();
            log.info("InfluxDB client closed");
        }

        log.info("InfluxDB polling source cancelled");
    }
}
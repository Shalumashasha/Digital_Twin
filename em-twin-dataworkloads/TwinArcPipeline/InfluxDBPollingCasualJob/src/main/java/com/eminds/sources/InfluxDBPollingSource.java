//working final

package com.eminds.sources;

import com.eminds.config.FlinkInfluxDBConfig;
import com.eminds.config.ConfigState;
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
import java.util.stream.Collectors;

public class InfluxDBPollingSource extends RichParallelSourceFunction<String> {
    private static final long serialVersionUID = 2L;
    private volatile boolean running = true;

    private FlinkInfluxDBConfig config; // Not final, updated from state
    private transient Logger log;
    private transient InfluxDBClient influxDBClient;
    private transient QueryApi queryApi;
    private transient DateTimeFormatter csvTimestampFormatter;

    // State for sliding window
    private transient Instant lastPollTime;
    private transient List<Map<String, Object>> recordBuffer;

    public InfluxDBPollingSource(FlinkInfluxDBConfig config) {
        this.config = config;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        log = LoggerFactory.getLogger(InfluxDBPollingSource.class);

        initializeInfluxDBClient();

        csvTimestampFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
                .withZone(ZoneId.of("UTC"));

        // Initialize lastPollTime to a sufficiently old value or the start of the desired range
        // For continuous polling, we might want to start from now or a configured historical point.
        // Increasing lookback to 7 days to ensure we catch test data.
        lastPollTime = Instant.now().minus(7, ChronoUnit.DAYS);
        recordBuffer = new ArrayList<>();

        log.info("InfluxDB polling source initialized");
        log.info("   Initial monitored fields: {}", config.getMonitoredFields().size());
        log.info("   Lookback period: 7 days (from {})", lastPollTime);
    }

    private void initializeInfluxDBClient() {
        if (influxDBClient != null) {
            influxDBClient.close();
            log.info("Closed existing InfluxDB client.");
        }

        log.info("Initializing InfluxDB client with URL: {}, Org: {}, Bucket: {}",
                config.getInfluxUrl(), config.getInfluxOrg(), config.getInfluxBucket());

        influxDBClient = InfluxDBClientFactory.create(
                config.getInfluxUrl(),
                config.getInfluxToken().toCharArray(),
                config.getInfluxOrg(),
                config.getInfluxBucket()
        );
        queryApi = influxDBClient.getQueryApi();
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        log.info("Starting continuous polling (event-driven simulation)");

        int pollCount = 0;
        while (running) {
            try {
                // Refresh config from global state
                FlinkInfluxDBConfig globalConfig = ConfigState.getConfig();
                if (globalConfig != null) {
                    // Check if InfluxDB connection details have changed
                    boolean connectionChanged = !Objects.equals(this.config.getInfluxUrl(), globalConfig.getInfluxUrl()) ||
                            !Objects.equals(this.config.getInfluxToken(), globalConfig.getInfluxToken()) ||
                            !Objects.equals(this.config.getInfluxOrg(), globalConfig.getInfluxOrg()) ||
                            !Objects.equals(this.config.getInfluxBucket(), globalConfig.getInfluxBucket());

                    this.config = globalConfig;

                    if (connectionChanged) {
                        log.info("InfluxDB connection configuration changed. Re-initializing client...");
                        initializeInfluxDBClient();
                    }
                }

                pollCount++;

                // Log at INFO periodically or for the first few polls to debug
                if (pollCount <= 5 || pollCount % 60 == 0) {
                    log.info("Polling InfluxDB, poll count: {}", pollCount);
                }

                // Build query for data since lastPollTime
                String fluxQuery = buildQuery();

                if (pollCount <= 5) {
                    log.info("Executing Flux query: {}", fluxQuery);
                } else {
                    log.debug("Executing Flux query: {}", fluxQuery);
                }

                List<FluxTable> queryResults = queryApi.query(fluxQuery);
                List<Map<String, Object>> newRecords = extractRecords(queryResults);

                // Filter out records that are exactly equal to lastPollTime (duplicates due to inclusive range)
                // This is a safety check in case adding 1ms isn't enough or if we haven't updated lastPollTime yet
                List<Map<String, Object>> trulyNewRecords = new ArrayList<>();
                for (Map<String, Object> record : newRecords) {
                    Instant recordTime = (Instant) record.get("_internal_time");
                    if (recordTime != null && recordTime.isAfter(lastPollTime)) {
                        trulyNewRecords.add(record);
                    }
                }

                if (!trulyNewRecords.isEmpty()) {
                    log.info("Found {} new records from InfluxDB.", trulyNewRecords.size());

                    // Update lastPollTime to the timestamp of the latest record
                    // This ensures we don't re-read old data.
                    // Assuming records are sorted by time, the last one is the latest.
                    Instant latestRecordTime = (Instant) trulyNewRecords.get(trulyNewRecords.size() - 1).get("_internal_time");
                    if (latestRecordTime != null) {
                        lastPollTime = latestRecordTime;
                        log.debug("Updated lastPollTime to: {}", lastPollTime);
                    }

                    // Add new records to buffer
                    recordBuffer.addAll(trulyNewRecords);

                    // Process sliding window
                    int windowSize = config.getRecordThreshold();
                    int slideStep = config.getSlideStep();

                    // While we have enough records for a full window
                    while (recordBuffer.size() >= windowSize) {
                        // Create a window of size 'windowSize'
                        List<Map<String, Object>> window = new ArrayList<>(recordBuffer.subList(0, windowSize));

                        log.info("Window full ({} records). Emitting window.", window.size());

                        String csvOutput = generateCSV(window);
                        if (!csvOutput.isEmpty()) {
                            ctx.collect(csvOutput);
                            log.info("Emitted window of {} records.", window.size());
                        }

                        // Slide the window: remove 'slideStep' oldest records
                        // Ensure we don't remove more than we have
                        int toRemove = Math.min(slideStep, recordBuffer.size());
                        recordBuffer.subList(0, toRemove).clear();

                        log.debug("Slid window by {}. Remaining buffer size: {}", toRemove, recordBuffer.size());
                    }

                    if (recordBuffer.size() < windowSize) {
                        log.info("Buffered {} records. Waiting for window size {}.",
                                recordBuffer.size(), windowSize);
                    }
                } else {
                    if (pollCount <= 5 || pollCount % 60 == 0) {
                        log.info("No new records found in this poll.");
                    } else {
                        log.debug("No new records found in this poll.");
                    }
                }

                // Sleep for a short duration to prevent CPU spinning
                // This simulates event-driven behavior by checking frequently
                Thread.sleep(1000); // 1 second delay

            } catch (InterruptedException e) {
                log.warn("InfluxDB polling source interrupted.", e);
                running = false;
            } catch (Exception e) {
                log.error("Error while polling InfluxDB: {}", e.getMessage(), e);
                // On error, wait for a longer period before retrying to avoid hammering the DB
                Thread.sleep(TimeUnit.MINUTES.toMillis(1)); // Wait 1 minute on error
            }
        }
    }

    private String buildQuery() {
        // Filter out special fields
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
                .collect(Collectors.joining(" or "));

        // Use absolute time range
        // IMPORTANT: Flux range start is inclusive. We rely on code-side filtering to handle exact matches
        // or we could add a small epsilon here, but code-side filtering is safer for precision.
        return String.format(
                "from(bucket: \"%s\") " +
                        "|> range(start: %s) " +
                        "|> filter(fn: (r) => r[\"_measurement\"] == \"%s\") " +
                        "|> filter(fn: (r) => r[\"asset_id\"] == \"%s\") " +
                        "|> filter(fn: (r) => r[\"sub_asset_id\"] == \"%s\") " +
                        "|> filter(fn: (r) => %s) " +
                        "|> sort(columns: [\"source_timestamp\", \"sensor_type\"])",
                config.getInfluxBucket(),
                lastPollTime.toString(), // Instant.toString() returns ISO-8601
                config.getMeasurementId(),
                config.getAssetId(),
                config.getSubAssetId(),
                sensorTypeFilter
        );
    }

    private List<Map<String, Object>> extractRecords(List<FluxTable> results) {
        List<Map<String, Object>> records = new ArrayList<>();
        if (results.isEmpty()) return records;

        Map<Instant, String> timeToSourceTimestamp = new HashMap<>();
        Map<String, Instant> sourceTimestampToTime = new HashMap<>();
        Map<String, Map<String, Object>> timestampData = new LinkedHashMap<>();

        // First pass: Extract source_timestamp mappings
        for (FluxTable table : results) {
            for (FluxRecord record : table.getRecords()) {
                String field = getRecordValue(record, "_field");
                if ("source_timestamp".equals(field)) {
                    Instant time = record.getTime();
                    Object value = record.getValue();
                    if (time != null && value != null) {
                        String valStr = value.toString();
                        if (valStr.length() > 19 && valStr.contains(".")) {
                            valStr = valStr.replaceAll("\\.\\d+", "");
                        }
                        timeToSourceTimestamp.put(time, valStr);
                        sourceTimestampToTime.put(valStr, time);
                    }
                }
            }
        }

        // Second pass: Group sensor values by source_timestamp
        for (FluxTable table : results) {
            for (FluxRecord record : table.getRecords()) {
                String sensorType = getRecordValue(record, "sensor_type");
                String field = getRecordValue(record, "_field");
                Object value = record.getValue();
                Instant time = record.getTime();

                if ("source_timestamp".equals(field)) continue;
                if (sensorType == null || time == null) continue;

                String sourceTimestamp = timeToSourceTimestamp.get(time);
                if (sourceTimestamp == null) {
                    sourceTimestamp = findNearestSourceTimestamp(timeToSourceTimestamp, time);
                }
                if (sourceTimestamp == null) continue;

                String finalSourceTimestamp = sourceTimestamp;
                Map<String, Object> sensorRow = timestampData.computeIfAbsent(
                        sourceTimestamp, k -> {
                            Map<String, Object> map = new LinkedHashMap<>();
                            map.put("_internal_time", sourceTimestampToTime.get(finalSourceTimestamp));
                            map.put("_source_timestamp", k);
                            return map;
                        }
                );

                if ("date_time".equals(sensorType)) {
                    sensorRow.put(sensorType, sourceTimestamp);
                } else if ("value".equals(field)) {
                    sensorRow.put(sensorType, value);
                } else if ("value_string".equals(field) && !sensorRow.containsKey(sensorType)) {
                    sensorRow.put(sensorType, value);
                }
            }
        }

        // Convert map to list and sort by internal time
        records.addAll(timestampData.values());
        records.sort((r1, r2) -> {
            Instant t1 = (Instant) r1.get("_internal_time");
            Instant t2 = (Instant) r2.get("_internal_time");
            if (t1 == null && t2 == null) return 0;
            if (t1 == null) return -1;
            if (t2 == null) return 1;
            return t1.compareTo(t2);
        });

        return records;
    }

    private String generateCSV(List<Map<String, Object>> records) {
        if (records.isEmpty()) return "";

        StringBuilder csv = new StringBuilder();

        // Header row
        List<String> headers = new ArrayList<>();
        headers.add("date_time");
        headers.add("project_id");
        headers.add("asset_id");
        headers.add("sub_asset_id");

        // Add other monitored fields, excluding date_time and turbine_id
        for (String field : config.getMonitoredFields()) {
            if (!"date_time".equals(field) && !"turbine_id".equals(field)) {
                headers.add(field);
            }
        }
        csv.append(String.join(",", headers)).append("\n");

        for (Map<String, Object> sensorValues : records) {
            // 1. date_time
            Object dateTimeVal = sensorValues.get("date_time");
            if (dateTimeVal == null) dateTimeVal = sensorValues.get("_source_timestamp");
            csv.append(dateTimeVal != null ? dateTimeVal : "").append(",");

            // 2. project_id
            csv.append(config.getProjectId()).append(",");

            // 3. asset_id
            csv.append(config.getAssetId()).append(",");

            // 4. sub_asset_id
            csv.append(config.getSubAssetId());

            // 5. Other fields
            for (String sensorField : config.getMonitoredFields()) {
                if (!"date_time".equals(sensorField) && !"turbine_id".equals(sensorField)) {
                    csv.append(",");
                    Object value = sensorValues.get(sensorField);
                    if (value != null) {
                        csv.append(formatValue(value, sensorField));
                    }
                }
            }
            csv.append("\n");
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
        if (value == null) return "";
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


//working final

package com.eminds.sinks;

import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.WriteApi;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class InfluxDBConnectionFactory {
    private static final Logger LOG = LoggerFactory.getLogger(InfluxDBConnectionFactory.class);

    public static WriteApi createWriteApi(String url, String token, String org, String bucket) {
        try {
            LOG.info("Creating InfluxDB connection - URL: {}, Org: {}, Bucket: {}", url, org, bucket);
            InfluxDBClient client = InfluxDBClientFactory.create(url, token.toCharArray(), org, bucket);

            // Test connection
            boolean healthy = client.ping();
            if (!healthy) {
                throw new RuntimeException("InfluxDB connection is not healthy");
            }

            LOG.info("InfluxDB connection established successfully");
            return client.makeWriteApi();
        } catch (Exception e) {
            LOG.error("Failed to create InfluxDB client", e);
            throw new RuntimeException("Failed to create InfluxDB client: " + e.getMessage(), e);
        }
    }
}
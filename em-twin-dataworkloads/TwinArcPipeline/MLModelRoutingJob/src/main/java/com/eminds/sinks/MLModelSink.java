//working final

package com.eminds.sinks;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.WriteApiBlocking;
import com.influxdb.client.domain.WritePrecision;
import com.influxdb.client.write.Point;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

public class MLModelSink extends RichSinkFunction<String> {
    private static final Logger LOG = LoggerFactory.getLogger(MLModelSink.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private String responseString;

    private transient InfluxDBClient influxDBClient;
    private transient WriteApiBlocking writeApi;

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        // InfluxDB client will be initialized per request based on config from
        // broadcast
    }

    @Override
    public void invoke(String mlRequest, Context context) throws Exception {
        try {
            JsonNode rootNode = objectMapper.readTree(mlRequest);
            JsonNode metaNode = rootNode.get("meta");
            JsonNode payloadNode = rootNode.get("payload");

            String endpointUrl = metaNode.get("endpoint_url").asText();
            String modelName = metaNode.get("model_name").asText();

            // Send to ML Model
            boolean success = sendToMLEndpoint(payloadNode.toString(), endpointUrl, modelName);

            if (success) {
                LOG.info("✓ Successfully sent data to {} model ({})", modelName, metaNode.get("model_type").asText());
                // Sink response to InfluxDB
                sinkToInfluxDB(rootNode, metaNode, responseString);
            } else {
                LOG.error("✗ Failed to send data to {} model", modelName);
            }

        } catch (Exception e) {
            LOG.error("Error processing ML request: {}", e.getMessage(), e);
        }
    }

    private boolean sendToMLEndpoint(String requestBody, String endpointUrl, String modelName) {
        HttpURLConnection connection = null;
        try {
            // Create a trust manager that does not validate certificate chains
            javax.net.ssl.TrustManager[] trustAllCerts = new javax.net.ssl.TrustManager[] {
                    new javax.net.ssl.X509TrustManager() {
                        public java.security.cert.X509Certificate[] getAcceptedIssuers() {
                            return null;
                        }

                        public void checkClientTrusted(
                                java.security.cert.X509Certificate[] certs, String authType) {
                        }

                        public void checkServerTrusted(
                                java.security.cert.X509Certificate[] certs, String authType) {
                        }
                    }
            };

            // Install the all-trusting trust manager
            javax.net.ssl.SSLContext sc = javax.net.ssl.SSLContext.getInstance("SSL");
            sc.init(null, trustAllCerts, new java.security.SecureRandom());
            javax.net.ssl.HttpsURLConnection.setDefaultSSLSocketFactory(sc.getSocketFactory());

            // Create all-trusting host name verifier
            javax.net.ssl.HostnameVerifier allHostsValid = new javax.net.ssl.HostnameVerifier() {
                public boolean verify(String hostname, javax.net.ssl.SSLSession session) {
                    return true;
                }
            };

            // Install the all-trusting host verifier
            javax.net.ssl.HttpsURLConnection.setDefaultHostnameVerifier(allHostsValid);

            if (!endpointUrl.startsWith("http://") && !endpointUrl.startsWith("https://")) {
                endpointUrl = "http://" + endpointUrl;
            }
            URL url = new URL(endpointUrl);
            connection = (HttpURLConnection) url.openConnection();

            if (connection instanceof javax.net.ssl.HttpsURLConnection) {
                ((javax.net.ssl.HttpsURLConnection) connection).setSSLSocketFactory(sc.getSocketFactory());
                ((javax.net.ssl.HttpsURLConnection) connection).setHostnameVerifier(allHostsValid);
            }

            connection.setRequestMethod("POST");
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setRequestProperty("Accept", "application/json");
            connection.setDoOutput(true);
            connection.setConnectTimeout(5000);
            connection.setReadTimeout(5000);

            try (OutputStream os = connection.getOutputStream()) {
                byte[] input = requestBody.getBytes(StandardCharsets.UTF_8);
                os.write(input, 0, input.length);
            }

            int responseCode = connection.getResponseCode();
            if (responseCode == HttpURLConnection.HTTP_OK) {
                try (BufferedReader br = new BufferedReader(
                        new InputStreamReader(connection.getInputStream(), StandardCharsets.UTF_8))) {
                    StringBuilder response = new StringBuilder();
                    String responseLine;
                    while ((responseLine = br.readLine()) != null) {
                        response.append(responseLine.trim());
                    }
                    this.responseString = response.toString();
                }
                return true;
            } else {
                LOG.warn("ML Endpoint returned code: {}", responseCode);
                return false;
            }

        } catch (Exception e) {
            LOG.error("Network error sending to ML endpoint {}: {}", endpointUrl, e.getMessage(), e);
            return false;
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    private void sinkToInfluxDB(JsonNode requestRoot, JsonNode metaNode, String responseJson) throws Exception {
        InfluxDBClient client = null;
        try {
            String influxDbUrl = metaNode.get("influx_db_url").asText();
            String influxDbToken = metaNode.get("influx_db_token").asText();
            String influxDbOrg = metaNode.get("influx_db_org").asText();
            String influxDbBucket = metaNode.get("influx_db_bucket").asText();

            // Validate InfluxDB configuration
            if (influxDbUrl == null || influxDbUrl.isEmpty() || influxDbToken == null || influxDbToken.isEmpty()) {
                LOG.warn("InfluxDB configuration is missing or invalid. Skipping write.");
                return;
            }

            // Create InfluxDB client
            client = InfluxDBClientFactory.create(
                    influxDbUrl,
                    influxDbToken.toCharArray(),
                    influxDbOrg,
                    influxDbBucket);
            WriteApiBlocking writeApi = client.getWriteApiBlocking();

            // Extract metadata
            String projectId = metaNode.get("project_id").asText();
            String assetId = metaNode.get("asset_id").asText();
            String modelType = metaNode.get("model_type").asText();
            String modelName = metaNode.get("model_name").asText();

            // Extract subasset_id from response
            JsonNode responseNode = objectMapper.readTree(responseJson);
            String subassetId = responseNode.has("sub_asset_id") ? responseNode.get("sub_asset_id").asText()
                    : (responseNode.has("Component") ? responseNode.get("Component").asText() : modelType);

            // Extract date_time from response or request
            String dateTime = null;
            if (responseNode.has("turbine_summaries") && responseNode.get("turbine_summaries").isArray()
                    && responseNode.get("turbine_summaries").size() > 0) {
                dateTime = responseNode.get("turbine_summaries").get(0).get("date_time").asText();
            } else if (requestRoot.get("payload").has("records") && requestRoot.get("payload").get("records").isArray()
                    && requestRoot.get("payload").get("records").size() > 0) {
                dateTime = requestRoot.get("payload").get("records").get(0).get("date_time").asText();
            }

            // Create InfluxDB point with measurement = project_id, tags = asset_id &
            // subasset_id
            Point point = Point.measurement(projectId)
                    .addTag("asset_id", assetId)
                    .addTag("subasset_id", subassetId)
                    .addTag("model_type", modelType)
                    .addField("model_name", modelName)
                    .addField("response", responseJson)
                    .addField("date_time", dateTime != null ? dateTime : "")
                    .time(Instant.now(), WritePrecision.MS);

            writeApi.writePoint(point);
            LOG.info("✓ Sunk response to InfluxDB measurement '{}' for asset: {}, subasset: {}", projectId, assetId,
                    subassetId);

        } catch (Exception e) {
            LOG.error("Failed to sink response to InfluxDB: {}", e.getMessage(), e);
            throw e;
        } finally {
            if (client != null) {
                client.close();
            }
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
    }
}

//working final

package com.eminds.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.util.List;
import java.util.Map;

@JsonIgnoreProperties(ignoreUnknown = true)
public class OutputConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private String kafkaUrl;
    private String kafkaTopic;

    @JsonProperty("asset.id")
    private String assetId;
    
    // InfluxDB Config
    @JsonProperty("influx.url")
    private String influxDbUrl;

    @JsonProperty("influx.token")
    private String influxDbToken;

    @JsonProperty("influx.org")
    private String influxDbOrg;

    @JsonProperty("influx.bucket")
    private String influxDbBucket;

    @JsonProperty("measurement.id")
    private String influxDbMeasurement;

    @JsonProperty("project.id")
    private String influxDbProjectId;

    private List<String> sensorNames;
    private Map<String, Object> advancedConfig;

    public OutputConfig() {}

    public OutputConfig(String kafkaUrl, String kafkaTopic,
                        String assetId, List<String> sensorNames) {
        this.kafkaUrl = kafkaUrl;
        this.kafkaTopic = kafkaTopic;
        this.assetId = assetId;
        this.sensorNames = sensorNames;
    }

    // Getters and Setters
    public String getKafkaUrl() { return kafkaUrl; }
    public void setKafkaUrl(String kafkaUrl) { this.kafkaUrl = kafkaUrl; }

    public String getKafkaTopic() { return kafkaTopic; }
    public void setKafkaTopic(String kafkaTopic) { this.kafkaTopic = kafkaTopic; }

    public String getAssetId() { return assetId; }
    public void setAssetId(String assetId) { this.assetId = assetId; }

    public String getInfluxDbUrl() { return influxDbUrl; }
    public void setInfluxDbUrl(String influxDbUrl) { this.influxDbUrl = influxDbUrl; }

    public String getInfluxDbToken() { return influxDbToken; }
    public void setInfluxDbToken(String influxDbToken) { this.influxDbToken = influxDbToken; }

    public String getInfluxDbOrg() { return influxDbOrg; }
    public void setInfluxDbOrg(String influxDbOrg) { this.influxDbOrg = influxDbOrg; }

    public String getInfluxDbBucket() { return influxDbBucket; }
    public void setInfluxDbBucket(String influxDbBucket) { this.influxDbBucket = influxDbBucket; }

    public String getInfluxDbMeasurement() { return influxDbMeasurement; }
    public void setInfluxDbMeasurement(String influxDbMeasurement) { this.influxDbMeasurement = influxDbMeasurement; }

    public String getInfluxDbProjectId() { return influxDbProjectId; }
    public void setInfluxDbProjectId(String influxDbProjectId) { this.influxDbProjectId = influxDbProjectId; }

    public List<String> getSensorNames() { return sensorNames; }
    public void setSensorNames(List<String> sensorNames) { this.sensorNames = sensorNames; }

    public Map<String, Object> getAdvancedConfig() { return advancedConfig; }
    public void setAdvancedConfig(Map<String, Object> advancedConfig) { this.advancedConfig = advancedConfig; }

    @Override
    public String toString() {
        return "OutputConfig{" +
                "kafkaUrl='" + kafkaUrl + '\'' +
                ", kafkaTopic='" + kafkaTopic + '\'' +
                ", assetId='" + assetId + '\'' +
                ", sensorCount=" + (sensorNames != null ? sensorNames.size() : 0) +
                '}';
    }
}
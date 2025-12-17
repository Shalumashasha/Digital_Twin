//working final

package com.eminds.models;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Map;
import java.util.Objects;

public class SensorRecord {
    @JsonProperty("asset_id")
    private String asset_id;

    @JsonProperty("sensor_type")
    private String sensor_type;

    @JsonProperty("timestamp")
    private String timestamp;

    @JsonProperty("sensor_data")
    private Map<String, Object> sensor_data;

    public SensorRecord() {
    }

    public SensorRecord(String asset_id, String sensor_type, String timestamp,
            Map<String, Object> sensor_data) {
        this.asset_id = asset_id;
        this.sensor_type = sensor_type;
        this.timestamp = timestamp;
        this.sensor_data = sensor_data;
    }

    // Getters and Setters
    @JsonProperty("asset_id")
    public String getAssetId() {
        return asset_id;
    }

    public void setAssetId(String asset_id) {
        this.asset_id = asset_id;
    }

    @JsonProperty("sensor_type")
    public String getSensorType() {
        return sensor_type;
    }

    public void setSensorType(String sensor_type) {
        this.sensor_type = sensor_type;
    }

    @JsonProperty("timestamp")
    public String getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    @JsonProperty("sensor_data")
    public Map<String, Object> getSensorData() {
        return sensor_data;
    }

    public void setSensorData(Map<String, Object> sensor_data) {
        this.sensor_data = sensor_data;
    }

    public Double getValue() {
        if (sensor_data != null && sensor_data.containsKey("value")) {
            Object value = sensor_data.get("value");
            if (value instanceof Number) {
                return ((Number) value).doubleValue();
            } else if (value instanceof String) {
                try {
                    return Double.parseDouble((String) value);
                } catch (NumberFormatException e) {
                    return null;
                }
            }
        }
        return null;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o)
            return true;
        if (o == null || getClass() != o.getClass())
            return false;
        SensorRecord that = (SensorRecord) o;
        return Objects.equals(asset_id, that.asset_id) &&
                Objects.equals(sensor_type, that.sensor_type) &&
                Objects.equals(timestamp, that.timestamp) &&
                Objects.equals(sensor_data, that.sensor_data);
    }

    @Override
    public int hashCode() {
        return Objects.hash(asset_id, sensor_type, timestamp, sensor_data);
    }

    @Override
    public String toString() {
        return "SensorRecord{" +
                "asset_id='" + asset_id + '\'' +
                ", sensor_type='" + sensor_type + '\'' +
                ", timestamp='" + timestamp + '\'' +
                ", sensor_data=" + sensor_data +
                '}';
    }
}
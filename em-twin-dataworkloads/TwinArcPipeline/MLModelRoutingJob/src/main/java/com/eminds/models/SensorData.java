//working final

package com.eminds.models;

import java.util.Map;
import java.util.Objects;

public class SensorData {
    private String deviceId;
    private String modelType;
    private long timestamp;
    private Map<String, Double> measurements;

    public SensorData() {}

    public SensorData(String deviceId, String modelType, long timestamp, Map<String, Double> measurements) {
        this.deviceId = deviceId;
        this.modelType = modelType;
        this.timestamp = timestamp;
        this.measurements = measurements;
    }

    // Getters and Setters
    public String getDeviceId() { return deviceId; }
    public void setDeviceId(String deviceId) { this.deviceId = deviceId; }

    public String getModelType() { return modelType; }
    public void setModelType(String modelType) { this.modelType = modelType; }

    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }

    public Map<String, Double> getMeasurements() { return measurements; }
    public void setMeasurements(Map<String, Double> measurements) { this.measurements = measurements; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SensorData that = (SensorData) o;
        return timestamp == that.timestamp &&
                Objects.equals(deviceId, that.deviceId) &&
                Objects.equals(modelType, that.modelType) &&
                Objects.equals(measurements, that.measurements);
    }

    @Override
    public int hashCode() {
        return Objects.hash(deviceId, modelType, timestamp, measurements);
    }

    @Override
    public String toString() {
        return "SensorData{" +
                "deviceId='" + deviceId + '\'' +
                ", modelType='" + modelType + '\'' +
                ", timestamp=" + timestamp +
                ", measurements=" + measurements +
                '}';
    }
}
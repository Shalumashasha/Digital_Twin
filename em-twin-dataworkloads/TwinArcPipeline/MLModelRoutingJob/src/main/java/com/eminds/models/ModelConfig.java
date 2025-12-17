//working final

package com.eminds.models;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;
import java.util.Map;
import java.util.Objects;

@JsonIgnoreProperties(ignoreUnknown = true)
public class ModelConfig {
    private String modelType;
    private String modelName;
    private String endpointUrl;
    private List<String> inputColumns;
    private Map<String, String> headers;
    private int timeoutMs;

    private List<String> sensorTypes;
    private String influxDbUrl;
    private String influxDbToken;
    private String influxDbOrg;
    private String influxDbBucket;

    public ModelConfig() {
    }

    public ModelConfig(String modelType, String modelName, String endpointUrl,
            List<String> inputColumns, Map<String, String> headers,
            int timeoutMs, List<String> sensorTypes,
            String influxDbUrl, String influxDbToken, String influxDbOrg, String influxDbBucket) {
        this.modelType = modelType;
        this.modelName = modelName;
        this.endpointUrl = endpointUrl;
        this.inputColumns = inputColumns;
        this.headers = headers;
        this.timeoutMs = timeoutMs;
        this.sensorTypes = sensorTypes;
        this.influxDbUrl = influxDbUrl;
        this.influxDbToken = influxDbToken;
        this.influxDbOrg = influxDbOrg;
        this.influxDbBucket = influxDbBucket;
    }

    // Getters and Setters
    public String getModelType() {
        return modelType;
    }

    public void setModelType(String modelType) {
        this.modelType = modelType;
    }

    public String getModelName() {
        return modelName;
    }

    public void setModelName(String modelName) {
        this.modelName = modelName;
    }

    public String getEndpointUrl() {
        return endpointUrl;
    }

    public void setEndpointUrl(String endpointUrl) {
        this.endpointUrl = endpointUrl;
    }

    public List<String> getInputColumns() {
        return inputColumns;
    }

    public void setInputColumns(List<String> inputColumns) {
        this.inputColumns = inputColumns;
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    public void setHeaders(Map<String, String> headers) {
        this.headers = headers;
    }

    public int getTimeoutMs() {
        return timeoutMs;
    }

    public void setTimeoutMs(int timeoutMs) {
        this.timeoutMs = timeoutMs;
    }

    public List<String> getSensorTypes() {
        return sensorTypes;
    }

    public void setSensorTypes(List<String> sensorTypes) {
        this.sensorTypes = sensorTypes;
    }

    public String getInfluxDbUrl() {
        return influxDbUrl;
    }

    public void setInfluxDbUrl(String influxDbUrl) {
        this.influxDbUrl = influxDbUrl;
    }

    public String getInfluxDbToken() {
        return influxDbToken;
    }

    public void setInfluxDbToken(String influxDbToken) {
        this.influxDbToken = influxDbToken;
    }

    public String getInfluxDbOrg() {
        return influxDbOrg;
    }

    public void setInfluxDbOrg(String influxDbOrg) {
        this.influxDbOrg = influxDbOrg;
    }

    public String getInfluxDbBucket() {
        return influxDbBucket;
    }

    public void setInfluxDbBucket(String influxDbBucket) {
        this.influxDbBucket = influxDbBucket;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o)
            return true;
        if (o == null || getClass() != o.getClass())
            return false;
        ModelConfig that = (ModelConfig) o;
        return timeoutMs == that.timeoutMs &&
                Objects.equals(modelType, that.modelType) &&
                Objects.equals(modelName, that.modelName) &&
                Objects.equals(endpointUrl, that.endpointUrl) &&
                Objects.equals(inputColumns, that.inputColumns) &&
                Objects.equals(headers, that.headers) &&
                Objects.equals(sensorTypes, that.sensorTypes) &&
                Objects.equals(influxDbUrl, that.influxDbUrl) &&
                Objects.equals(influxDbToken, that.influxDbToken) &&
                Objects.equals(influxDbOrg, that.influxDbOrg) &&
                Objects.equals(influxDbBucket, that.influxDbBucket);
    }

    @Override
    public int hashCode() {
        return Objects.hash(modelType, modelName, endpointUrl, inputColumns, headers, timeoutMs, sensorTypes, influxDbUrl,
                influxDbToken, influxDbOrg, influxDbBucket);
    }

    @Override
    public String toString() {
        return "ModelConfig{" +
                "modelType='" + modelType + '\'' +
                ", modelName='" + modelName + '\'' +
                ", endpointUrl='" + endpointUrl + '\'' +
                ", inputColumns=" + inputColumns +
                ", headers=" + headers +
                ", timeoutMs=" + timeoutMs +
                ", sensorTypes=" + sensorTypes +
                ", influxDbUrl='" + influxDbUrl + '\'' +
                ", influxDbToken='" + influxDbToken + '\'' +
                ", influxDbOrg='" + influxDbOrg + '\'' +
                ", influxDbBucket='" + influxDbBucket + '\'' +
                '}';
    }
}
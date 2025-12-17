//working final

package com.eminds.config;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

public class DynamicConfig implements Serializable {
    private static final long serialVersionUID = 2L;

    private Map<String, String> configMap;
    private long timestamp;

    public DynamicConfig() {
        this.configMap = new HashMap<>();
        this.timestamp = System.currentTimeMillis();
    }

    public DynamicConfig(Map<String, String> configMap) {
        this.configMap = new HashMap<>(configMap);
        this.timestamp = System.currentTimeMillis();
    }

    // Getters and setters for POJO serialization
    public Map<String, String> getConfigMap() {
        return new HashMap<>(configMap);
    }

    public void setConfigMap(Map<String, String> configMap) {
        this.configMap = new HashMap<>(configMap);
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public String get(String key) {
        return configMap.get(key);
    }

    public String get(String key, String defaultValue) {
        return configMap.getOrDefault(key, defaultValue);
    }

    public void put(String key, String value) {
        configMap.put(key, value);
    }

    public boolean containsKey(String key) {
        return configMap.containsKey(key);
    }

    public Map<String, String> getAllConfigs() {
        return new HashMap<>(configMap);
    }

    public boolean isValid() {
        return !configMap.isEmpty();
    }

    public void merge(DynamicConfig other) {
        if (other != null && other.isValid()) {
            configMap.putAll(other.getAllConfigs());
        }
    }

    public void remove(String key) {
        configMap.remove(key);
    }

    public void clear() {
        configMap.clear();
    }

    public int size() {
        return configMap.size();
    }

    public boolean isEmpty() {
        return configMap.isEmpty();
    }

    public boolean containsValue(String value) {
        return configMap.containsValue(value);
    }

    @Override
    public String toString() {
        return "DynamicConfig{" +
                "configMap=" + configMap +
                ", timestamp=" + timestamp +
                ", size=" + configMap.size() +
                '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        DynamicConfig that = (DynamicConfig) o;

        if (timestamp != that.timestamp) return false;
        return configMap.equals(that.configMap);
    }

    @Override
    public int hashCode() {
        int result = configMap.hashCode();
        result = 31 * result + (int) (timestamp ^ (timestamp >>> 32));
        return result;
    }
}
//working final

package com.eminds.config;

public interface ConfigurationSource {
    FlinkInfluxDBConfig loadConfig(String[] args) throws IllegalArgumentException;
}
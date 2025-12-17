//working final

package com.eminds.config;

/**
 * Holds the global configuration state to be shared across operators in the same JVM.
 * This allows the Source and Sink to see updates applied by the BroadcastProcessFunction.
 */
public class ConfigState {
    private static volatile FlinkInfluxDBConfig currentConfig;

    public static void setConfig(FlinkInfluxDBConfig config) {
        currentConfig = config;
    }

    public static FlinkInfluxDBConfig getConfig() {
        return currentConfig;
    }
}

//working final

package com.eminds.config;

import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.ArrayList;
import java.util.List;

public class FlinkParameterToolConfigSource implements ConfigurationSource {
    private static final Logger LOG = LoggerFactory.getLogger(FlinkParameterToolConfigSource.class);

    @Override
    public AppConfig loadConfig(String[] args) throws IllegalArgumentException {
        LOG.info("Loading configuration with {} arguments", args.length);
        ParameterTool params;
        if (args.length == 1 && args[0].contains("--")) {
            params = parseMavenStyleArgs(args[0]);
        } else {
            params = ParameterTool.fromArgs(args);
        }

        AppConfig config = new AppConfig();
        config.setInputTopic(params.getRequired("input.topic"));
        config.setNodeId(params.getRequired("node.id"));
        config.setBootstrapServers(params.getRequired("bootstrap.servers"));
        config.setInfluxUrl(params.getRequired("influx.url"));
        config.setInfluxToken(params.getRequired("influx.token"));
        config.setInfluxOrg(params.getRequired("influx.org"));
        config.setInfluxBucket(params.getRequired("influx.bucket"));
        config.setProjectId(params.getRequired("project.id"));
        config.setSubAssetId(params.getRequired("sub.asset.id"));

        String sensorString = params.getRequired("sensor.columns");
        config.setSensorColumns(parseSensorColumns(sensorString));

        config.validateConfig();
        config.logConfig();
        return config;
    }

    private ParameterTool parseMavenStyleArgs(String argString) {
        List<String> argList = new ArrayList<>();
        String[] parts = argString.split("\\s+");
        for (int i = 0; i < parts.length; i++) {
            String part = parts[i].trim();
            if (part.startsWith("--")) {
                argList.add(part);
                if (i + 1 < parts.length && !parts[i + 1].startsWith("--")) {
                    argList.add(parts[i + 1]);
                    i++;
                }
            }
        }
        return ParameterTool.fromArgs(argList.toArray(new String[0]));
    }

    private List<String> parseSensorColumns(String sensorString) {
        String cleaned = sensorString.replace("\"", "").replace("'", "").trim();
        String[] parts = cleaned.split(",");
        List<String> columns = new ArrayList<>();
        for (String part : parts) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                columns.add(trimmed);
            }
        }
        return columns;
    }
}
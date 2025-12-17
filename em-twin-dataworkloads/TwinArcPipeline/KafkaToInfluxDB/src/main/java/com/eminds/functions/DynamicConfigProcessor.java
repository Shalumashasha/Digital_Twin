//working final

package com.eminds.functions;

import com.eminds.config.AppConfig;
import com.eminds.config.DynamicConfig;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DynamicConfigProcessor extends KeyedBroadcastProcessFunction<String, String, DynamicConfig, String> {
    private static final Logger LOG = LoggerFactory.getLogger(DynamicConfigProcessor.class);

    private final MapStateDescriptor<String, DynamicConfig> configDescriptor;
    private final AppConfig staticConfig;
    private final OutputTag<String> configOutputTag;

    public DynamicConfigProcessor(
            MapStateDescriptor<String, DynamicConfig> configDescriptor,
            AppConfig staticConfig,
            OutputTag<String> configOutputTag) {
        this.configDescriptor = configDescriptor;
        this.staticConfig = staticConfig;
        this.configOutputTag = configOutputTag;
    }

    @Override
    public void processElement(String data, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        // Get latest configuration from broadcast state
        ReadOnlyBroadcastState<String, DynamicConfig> broadcastState =
                ctx.getBroadcastState(configDescriptor);
        DynamicConfig currentConfig = broadcastState.get("default");

        if (currentConfig == null) {
            LOG.warn("No configuration available for data: {}", data);
            // Still forward data for processing
            out.collect(data);
            return;
        }

        // Forward data with configuration context
        out.collect(data);
    }

    @Override
    public void processBroadcastElement(DynamicConfig config, Context ctx, Collector<String> out) throws Exception {
        LOG.info("Updating configuration state: {}", config);
        BroadcastState<String, DynamicConfig> broadcastState = ctx.getBroadcastState(configDescriptor);
        broadcastState.put("default", config);

        // Output configuration update to side output
        ctx.output(configOutputTag, "CONFIG:" + config.toString());
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        LOG.info("Initializing with static configuration");
    }
}
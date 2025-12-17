//working final

package com.eminds.sources;

import com.eminds.config.AppConfig;
import com.eminds.models.ModelConfig;
import com.eminds.utils.JsonHelper;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.KafkaDeserializationSchema;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.util.Properties;

public class KafkaModelConfigSource {

    public static FlinkKafkaConsumer<ModelConfig> createConfigConsumer(AppConfig config) {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", config.getKafkaBrokers());
        properties.setProperty("group.id", "flink-config-consumer");
        properties.setProperty("auto.offset.reset", "latest");

        return new FlinkKafkaConsumer<>(
                config.getConfigTopic(),
                new ModelConfigDeserializationSchema(),
                properties);
    }

    private static class ModelConfigDeserializationSchema
            implements KafkaDeserializationSchema<ModelConfig> {

        @Override
        public ModelConfig deserialize(ConsumerRecord<byte[], byte[]> record) throws Exception {
            try {
                String json = new String(record.value(), "UTF-8");
                ModelConfig config = JsonHelper.fromJson(json, ModelConfig.class);
                System.out.println("Received config update: " + config.getModelType());
                return config;
            } catch (Exception e) {
                System.err.println("Error deserializing model config: " + e.getMessage());
                return null;
            }
        }

        @Override
        public TypeInformation<ModelConfig> getProducedType() {
            return TypeInformation.of(ModelConfig.class);
        }

        @Override
        public boolean isEndOfStream(ModelConfig nextElement) {
            return false;
        }
    }
}
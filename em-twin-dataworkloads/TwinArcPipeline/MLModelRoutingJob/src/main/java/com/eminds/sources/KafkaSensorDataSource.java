//working final

package com.eminds.sources;

import com.eminds.config.AppConfig;
import com.eminds.models.SensorRecord;
import com.eminds.utils.JsonHelper;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.KafkaDeserializationSchema;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.util.Properties;

public class KafkaSensorDataSource {

    public static FlinkKafkaConsumer<SensorRecord> createSensorDataConsumer(AppConfig config) {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", config.getKafkaBrokers());
        properties.setProperty("group.id", config.getConsumerGroup());
        properties.setProperty("auto.offset.reset", "earliest");

        return new FlinkKafkaConsumer<>(
                config.getSensorTopic(),
                new SensorRecordDeserializationSchema(),
                properties);
    }

    private static class SensorRecordDeserializationSchema
            implements KafkaDeserializationSchema<SensorRecord> {

        @Override
        public SensorRecord deserialize(ConsumerRecord<byte[], byte[]> record) throws Exception {
            try {
                String json = new String(record.value(), "UTF-8");
                SensorRecord sensorRecord = JsonHelper.fromJson(json, SensorRecord.class);

                // Debug log
                if (sensorRecord.getSensorType() != null) {
                    System.out.println("Received sensor: " + sensorRecord.getSensorType() +
                            " value: " + sensorRecord.getValue());
                }

                return sensorRecord;
            } catch (Exception e) {
                // Capture the raw JSON for debugging
                String rawJson = "";
                try {
                    rawJson = new String(record.value(), "UTF-8");
                } catch (Exception ignored) {
                }

                System.err.println("Error deserializing sensor record: " + e.getMessage());
                System.err.println("Raw JSON: " + rawJson);
                return null;
            }
        }

        @Override
        public TypeInformation<SensorRecord> getProducedType() {
            return TypeInformation.of(SensorRecord.class);
        }

        @Override
        public boolean isEndOfStream(SensorRecord nextElement) {
            return false;
        }
    }
}

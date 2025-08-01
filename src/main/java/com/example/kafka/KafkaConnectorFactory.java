package com.example.kafka;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;

public class KafkaConnectorFactory {
    public static <T> KafkaSource<T> createSource(KafkaConfig config, final DeserializationSchema<T> valueDeserializationSchema) {
        return KafkaSource.<T>builder()
                .setBootstrapServers(config.getBootstrapServers())
                .setTopics(config.getTopic())
                .setGroupId(config.getGroupId())
                .setStartingOffsets(config.getOffsetsInitializer())
                .setValueOnlyDeserializer(valueDeserializationSchema)
                .setProperties(config.getProperties())
                .build();
    }
}

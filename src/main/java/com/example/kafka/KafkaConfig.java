package com.example.kafka;

import lombok.AllArgsConstructor;
import lombok.Getter;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;

import java.util.Properties;

@Getter
@AllArgsConstructor
public class KafkaConfig {
    private static final OffsetsInitializer DEFAULT_OFFSETS_INITIALIZER = OffsetsInitializer.earliest();

    private final String topic;
    private final String groupId;
    private final String bootstrapServers;
    private final String startTimestamp;
    private final OffsetsInitializer offsetsInitializer;

    private final Properties properties;

    public KafkaConfig(String topic, String groupId, String bootstrapServers) {
        this.topic = topic;
        this.groupId = groupId;
        this.bootstrapServers = bootstrapServers;
        this.startTimestamp = null;
        this.offsetsInitializer = DEFAULT_OFFSETS_INITIALIZER;
        this.properties = new Properties();
    }

    public KafkaConfig(String topic, String groupId, String bootstrapServers, OffsetsInitializer offsetsInitializer) {
        this.topic = topic;
        this.groupId = groupId;
        this.bootstrapServers = bootstrapServers;
        this.startTimestamp = null;
        this.offsetsInitializer = offsetsInitializer;
        this.properties = new Properties();
    }

    public KafkaConfig(Properties properties) {
        this.topic = properties.getProperty("topic");
        this.groupId = properties.getProperty("group.id");
        this.bootstrapServers = properties.getProperty("bootstrap.servers");
        this.startTimestamp = properties.getProperty("startTimestamp");
        this.offsetsInitializer = properties.containsKey("startTimestamp")
                ? OffsetsInitializer.timestamp(Long.parseLong(properties.getProperty("startTimestamp")))
                : DEFAULT_OFFSETS_INITIALIZER;

        this.properties = properties;
    }

    public static KafkaConfig getByProperties(Properties properties) {
        return new KafkaConfig(properties);
    }
}

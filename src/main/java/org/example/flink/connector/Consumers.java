package org.example.flink.connector;


import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.example.flink.model.InputMessage;
import org.example.flink.schema.InputMessageDeserializationSchema;

import java.util.Properties;

public class Consumers {

    public static KafkaSource<String> createStringConsumerForTopic(String topic, String kafkaAddress, String kafkaGroup) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(kafkaAddress)
                .setTopics(topic) // Replace with your Kafka topic
                .setGroupId(kafkaGroup)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
    }

    public static KafkaSource<InputMessage> createInputMessageConsumer(String topic, String kafkaAddress, String kafkaGroup) {
        return KafkaSource.<InputMessage>builder()
                .setBootstrapServers(kafkaAddress)
                .setTopics(topic) // Replace with your Kafka topic
                .setGroupId(kafkaGroup)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new InputMessageDeserializationSchema())
                .build();
    }
}
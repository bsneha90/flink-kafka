package org.example.flink.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.example.flink.connector.Consumers;

import java.util.Properties;

public class FlinkKafkaConsumerExample {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Using KafkaSource (recommended for newer Flink versions)
        KafkaSource<String> source = Consumers.createStringConsumerForTopic("test-topic",
                "localhost:9092",
                "my-flink-consumer-group");

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source")
                .map(value -> "Processed: " + value.toUpperCase())
                .print(); // Or sink to another Kafka topic, database, etc.

        env.execute("Flink Kafka Consumer Job");
    }
}
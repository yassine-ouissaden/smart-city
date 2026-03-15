package com.smartcity.traffic.application.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class CameraEventProcessor {
    public static void main(String[] args) {
        System.out.println("Starting Camera Vision Rules Engine...");

        Properties consProps = new Properties();
        consProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consProps.put(ConsumerConfig.GROUP_ID_CONFIG, "camera-analytics-group");
        consProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consProps);
        consumer.subscribe(Collections.singletonList("sensor.camera.events"));

        Properties prodProps = new Properties();
        prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        KafkaProducer<String, String> producer = new KafkaProducer<>(prodProps);

        ObjectMapper mapper = new ObjectMapper();

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode json = mapper.readTree(record.value());
                        String intersectionId = json.get("intersectionId").asText();

                        System.err.println("\n🚨 CRITICAL INCIDENT AT " + intersectionId);
                        System.err.println("🚨 REASON: Camera Vision detected a vehicle collision.");
                        System.err.println("🚨 ACTION: Initiating Traffic Diversion Protocol.");
                        
                        // Push the Déviation command to the actuator topic
                        producer.send(new ProducerRecord<>(
                                "actuator.commands", intersectionId, "INITIATE_TRAFFIC_DIVERSION"
                        ));
                        System.out.println("------------------------------------------------------\n");

                    } catch (Exception e) {
                        System.err.println("Failed to parse camera event.");
                    }
                }
            }
        } finally {
            consumer.close();
            producer.close();
        }
    }
}
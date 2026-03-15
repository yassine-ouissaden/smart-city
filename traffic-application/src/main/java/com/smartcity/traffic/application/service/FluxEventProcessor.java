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
import java.util.*;

public class FluxEventProcessor {

    public static void main(String... args) {
        System.out.println("Starting City-Wide AI Rules Engine...");

        Properties consProps = new Properties();
        consProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consProps.put(ConsumerConfig.GROUP_ID_CONFIG, "traffic-analytics-group-1");
        consProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consProps);
        consumer.subscribe(Collections.singletonList("sensor.flux.raw"));

        Properties prodProps = new Properties();
        prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        KafkaProducer<String, String> producer = new KafkaProducer<>(prodProps);

        ObjectMapper mapper = new ObjectMapper();
        
        // Map to ensure each intersection has its own 10-second cooldown timer
        Map<String, Long> lastCommandTimeMap = new HashMap<>();

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode jsonNode = mapper.readTree(record.value());
                        String intersectionId = jsonNode.get("intersectionId").asText();
                        String roadId = jsonNode.get("sensorId").asText();
                        int flux = jsonNode.get("flux").asInt();
                        String light = jsonNode.get("light").asText();
                        int timer = jsonNode.get("timer").asInt();

                        // Get the last time we sent a command for THIS specific intersection
                        long lastTime = lastCommandTimeMap.getOrDefault(intersectionId, 0L);

                        // AI LOGIC: If a road has a RED light AND hits 10 cars
                        if ("RED".equals(light) && flux >= 10) {
                            
                            if (System.currentTimeMillis() - lastTime > 10000 && timer > 10) {
                                System.err.println("\n🚨 ADAPTIVE CONTROL TRIGGERED at " + intersectionId);
                                System.err.println("🚨 REASON: " + roadId + " reached 10 cars while waiting on RED.");
                                System.err.println("🚨 ACTION: Deducting 30s from opposing Green Light phase.");
                                
                                ProducerRecord<String, String> commandRecord = new ProducerRecord<>(
                                        "actuator.commands", intersectionId, "REDUCE_GREEN_TIMER:30_SECONDS"
                                );
                                producer.send(commandRecord);
                                
                                lastCommandTimeMap.put(intersectionId, System.currentTimeMillis());
                                System.out.println("------------------------------------------------------\n");
                            }
                        }
                    } catch (Exception e) {
                        System.err.println("Failed to parse event.");
                    }
                }
            }
        } finally {
            consumer.close();
            producer.close();
        }
    }
}
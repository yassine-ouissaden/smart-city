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

public class PollutionEventProcessor {

    public static void main(String[] args) {
        System.out.println("Starting Environmental Rules Engine...");

        // Consumer to read raw pollution data
        Properties consProps = new Properties();
        consProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consProps.put(ConsumerConfig.GROUP_ID_CONFIG, "pollution-analytics-group");
        consProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consProps);
        consumer.subscribe(Collections.singletonList("sensor.pollution.raw"));

        // Producer to publish Environmental Alerts
        Properties prodProps = new Properties();
        prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        KafkaProducer<String, String> producer = new KafkaProducer<>(prodProps);

        ObjectMapper mapper = new ObjectMapper();
        
        // Define the threshold (seuil)
        final double SEUIL = 75.0; 

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode jsonNode = mapper.readTree(record.value());
                        String intersectionId = jsonNode.get("intersectionId").asText();
                        double aqi = jsonNode.get("airQualityIndex").asDouble();

                        // The Business Logic: Si Pollution > seuil → Alerte environnementale
                        if (aqi > SEUIL) {
                            System.err.println("\n⚠️ ALERTE ENVIRONNEMENTALE at " + intersectionId);
                            System.err.println("⚠️ REASON: Pollution exceeded threshold (" + aqi + " AQI).");
                            
                            // Send the alert to Kafka so the dashboard can display it
                            String alertJson = String.format(
                                "{\"intersectionId\":\"%s\",\"alert\":\"Alerte environnementale: Qualité d'air dégradée\",\"aqi\":%.1f}",
                                intersectionId, aqi
                            );
                            producer.send(new ProducerRecord<>("environmental.alerts", intersectionId, alertJson));
                            System.out.println("------------------------------------------------------\n");
                        }
                    } catch (Exception e) {
                        System.err.println("Failed to parse pollution event.");
                    }
                }
            }
        } finally {
            consumer.close();
            producer.close();
        }
    }
}
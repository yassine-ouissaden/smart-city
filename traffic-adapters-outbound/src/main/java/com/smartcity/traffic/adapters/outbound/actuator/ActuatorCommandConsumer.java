package com.smartcity.traffic.adapters.outbound.actuator;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class ActuatorCommandConsumer {

    public static void main(String[] args) {
        System.out.println("Starting Outbound Actuator Service (Legacy Protocol Bridge)...");

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "traffic-actuator-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        // We listen to a new topic specifically for commands
        consumer.subscribe(Collections.singletonList("actuator.commands")); 
        
        LegacyTrafficLightClient trafficLightClient = new LegacyTrafficLightClient();

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> record : records) {
                    
                    String intersectionId = record.key();
                    String command = record.value();
                    
                    System.out.println("\n Received Command: " + command + " for " + intersectionId);
                    
                    // Trigger the physical traffic light change (extending green light by 30 seconds)
                    trafficLightClient.changeLightDuration(intersectionId, 30);
                }
            }
        } finally {
            consumer.close();
        }
    }
}
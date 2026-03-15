package com.smartcity.traffic.adapters.inbound.rmi;

import com.smartcity.traffic.domain.rmi.CameraService;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class RmiCameraPoller {
    public static void main(String[] args) {
        System.out.println("Starting RMI Client to poll Camera feeds...");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        Producer<String, String> producer = new KafkaProducer<>(props);

        String intersections[] = {"INT-RABAT-001", "INT-RABAT-002", "INT-RABAT-003"};
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);

        Runnable pollTask = () -> {
            try {
                // Connect to the RMI Registry over the network
                Registry registry = LocateRegistry.getRegistry("localhost", 1099);
                CameraService camera = (CameraService) registry.lookup("CameraService");

                for (String id : intersections) {
                    // Execute the Remote Method Invocation
                    if (camera.detectAccident(id)) {
                        String json = String.format("{\"intersectionId\":\"%s\",\"type\":\"ACCIDENT\"}", id);
                        producer.send(new ProducerRecord<>("sensor.camera.events", id, json));
                        System.out.println("📡 Forwarded Accident Alert to Kafka for " + id);
                    }
                }
            } catch (Exception e) {
                System.err.println("RMI Connection failed: Ensure Camera Server is running.");
            }
        };

        // Poll cameras every 4 seconds
        scheduler.scheduleAtFixedRate(pollTask, 0, 4, TimeUnit.SECONDS);
    }
}
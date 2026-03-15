package com.smartcity.traffic.adapters.inbound.mock;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class MockFluxSensor {

    static class IntersectionHardware {
        String id;
        String name;
        String activePhase = "NS";
        int phaseTimer = 60;
        List<String> roads = Arrays.asList("ROAD-1-NORTH", "ROAD-2-SOUTH", "ROAD-3-EAST", "ROAD-4-WEST");
        List<Integer> currentFlux;

        IntersectionHardware(String id, String name, int n, int s, int e, int w) {
            this.id = id;
            this.name = name;
            this.currentFlux = Arrays.asList(n, s, e, w);
        }
    }

    public static void main(String[] args) {
        System.out.println("Initializing City-Wide Hardware Sensors (JAX-WS Clients)...");

        List<IntersectionHardware> cityGrid = Arrays.asList(
            new IntersectionHardware("INT-RABAT-001", "Bab Zaer", 2, 2, 6, 6),
            new IntersectionHardware("INT-RABAT-002", "Agdal Plaza", 6, 6, 2, 2),
            new IntersectionHardware("INT-RABAT-003", "Hassan II", 4, 4, 4, 4)
        );

        // Keep the Kafka Consumer strictly for receiving AI Feedback to deduct the cars
        Properties consProps = new Properties();
        consProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consProps.put(ConsumerConfig.GROUP_ID_CONFIG, "sensor-feedback-group");
        consProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consProps);
        consumer.subscribe(Collections.singletonList("actuator.commands"));

        Thread feedbackThread = new Thread(() -> {
            try {
                while (true) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                    for (ConsumerRecord<String, String> record : records) {
                        if (record.value().contains("REDUCE_GREEN_TIMER")) {
                            for (IntersectionHardware hw : cityGrid) {
                                if (hw.id.equals(record.key())) {
                                    hw.phaseTimer = Math.max(1, hw.phaseTimer - 30);
                                }
                            }
                        }
                    }
                }
            } finally {
                consumer.close();
            }
        });
        feedbackThread.start();

        Random random = new Random();
        HttpClient httpClient = HttpClient.newHttpClient();
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
        
        Runnable sensorTask = () -> {
            for (IntersectionHardware hw : cityGrid) {
                hw.phaseTimer--;
                if (hw.phaseTimer <= 0) {
                    hw.activePhase = hw.activePhase.equals("NS")? "EW" : "NS";
                    hw.phaseTimer = 60;
                }

                for (int i = 0; i < hw.roads.size(); i++) {
                    boolean isGreen = (hw.activePhase.equals("NS") && (i == 0 || i == 1)) || 
                                      (hw.activePhase.equals("EW") && (i == 2 || i == 3));
                    
                    int currentCars = hw.currentFlux.get(i);
                    if (isGreen) {
                        currentCars = Math.max(0, currentCars - random.nextInt(3)); 
                    } else {
                        currentCars = Math.min(12, currentCars + random.nextInt(2)); 
                    }

                    hw.currentFlux.set(i, currentCars);
                    String lightColor = isGreen? "GREEN" : "RED";

                    // Formulate the strict JAX-WS SOAP Envelope
                    String soapXml = String.format(
                        "<soapenv:Envelope xmlns:soapenv=\"http://schemas.xmlsoap.org/soap/envelope/\" xmlns:flux=\"http://smartcity.com/flux\">" +
                        "<soapenv:Header/>" +
                        "<soapenv:Body>" +
                        "<flux:reportTrafficFlux>" +
                        "<sensorId>%s</sensorId>" +
                        "<intersectionId>%s</intersectionId>" +
                        "<flux>%d</flux>" +
                        "<light>%s</light>" +
                        "<timer>%d</timer>" +
                        "</flux:reportTrafficFlux>" +
                        "</soapenv:Body>" +
                        "</soapenv:Envelope>",
                        hw.roads.get(i), hw.id, currentCars, lightColor, hw.phaseTimer
                    );

                    try {
                        HttpRequest request = HttpRequest.newBuilder()
                           .uri(URI.create("http://localhost:8083/ws/flux"))
                           .header("Content-Type", "text/xml; charset=utf-8")
                           .POST(HttpRequest.BodyPublishers.ofString(soapXml))
                           .build();
                        httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                    } catch (Exception e) {
                        System.err.println("Network Error: Could not reach JAX-WS Server on port 8083");
                    }
                }
            }
        };

        scheduler.scheduleAtFixedRate(sensorTask, 0, 1, TimeUnit.SECONDS);
    }
}
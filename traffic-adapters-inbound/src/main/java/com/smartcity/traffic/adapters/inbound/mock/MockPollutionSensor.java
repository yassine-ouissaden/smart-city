package com.smartcity.traffic.adapters.inbound.mock;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class MockPollutionSensor {

    public static void main(String[] args) {
        System.out.println("Starting Mock Pollution Sensor (REST Client) for ALL 3 Intersections...");
        
        HttpClient client = HttpClient.newHttpClient();
        Random random = new Random();
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
        
        // Loop through all 3 city intersections
        List<String> intersections = Arrays.asList("INT-RABAT-001", "INT-RABAT-002", "INT-RABAT-003");

        Runnable sensorTask = () -> {
            for (String id : intersections) {
                // Generate a random AQI
                double simulatedAqi = 30.0 + (random.nextDouble() * 20.0) + (random.nextDouble() > 0.85? 60.0 : 0.0);
                
                // CRITICAL FIX: Use Locale.US to force a DOT instead of a COMMA for valid JSON
                String jsonPayload = String.format(Locale.US,
                    "{\"sensorId\":\"AQI-SENSOR-1\",\"intersectionId\":\"%s\",\"airQualityIndex\":%.1f,\"timestamp\":\"%s\"}",
                    id, simulatedAqi, Instant.now().toString()
                );

                HttpRequest request = HttpRequest.newBuilder()
                     .uri(URI.create("http://localhost:8082/api/v1/pollution/reading"))
                     .header("Content-Type", "application/json")
                     .POST(HttpRequest.BodyPublishers.ofString(jsonPayload))
                     .build();

                try {
                    HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                    System.out.println("☁️ Sensor " + id + " Sent Data: " + String.format(Locale.US, "%.1f", simulatedAqi) + " AQI | Server Reply: " + response.statusCode());
                } catch (Exception e) {
                    System.err.println("Connection failed. Is the REST Server running on port 8082?");
                }
            }
        };

        // Emit pollution data every 5 seconds
        scheduler.scheduleAtFixedRate(sensorTask, 0, 5, TimeUnit.SECONDS);
    }
}
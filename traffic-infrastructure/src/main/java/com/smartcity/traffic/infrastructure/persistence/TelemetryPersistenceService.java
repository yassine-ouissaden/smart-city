package com.smartcity.traffic.infrastructure.persistence;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import java.time.Instant;

@Service
public class TelemetryPersistenceService {

    private final TelemetryRepository repository;
    private final ObjectMapper mapper = new ObjectMapper();

    public TelemetryPersistenceService(TelemetryRepository repository) {
        this.repository = repository;
    }

    @KafkaListener(topics = "sensor.flux.raw", groupId = "database-persistence-group")
    public void persistTrafficData(String message) {
        try {
            JsonNode jsonNode = mapper.readTree(message);
            String intersectionId = jsonNode.get("intersectionId").asText();
            int flux = jsonNode.get("flux").asInt();
            Instant timestamp = Instant.parse(jsonNode.get("timestamp").asText());

            // Convert to JPA Entity and save to MySQL
            SensorTelemetryEntity entity = new SensorTelemetryEntity(intersectionId, flux, timestamp);
            repository.save(entity);
            
        } catch (Exception e) {
            System.err.println("Failed to persist data: " + e.getMessage());
        }
    }
}
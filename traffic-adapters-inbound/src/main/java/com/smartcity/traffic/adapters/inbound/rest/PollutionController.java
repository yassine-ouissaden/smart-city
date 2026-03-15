package com.smartcity.traffic.adapters.inbound.rest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.smartcity.traffic.domain.entity.PollutionData;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Properties;

@RestController
@RequestMapping("/api/v1/pollution")
public class PollutionController {

    private final KafkaProducer<String, String> producer;
    private final ObjectMapper mapper; // We removed the manual 'new' keyword

    // Spring Boot will automatically inject its pre-configured ObjectMapper here!
    public PollutionController(ObjectMapper mapper) {
        this.mapper = mapper; 
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        this.producer = new KafkaProducer<>(props);
    }

    @PostMapping("/reading")
    public ResponseEntity<String> receivePollutionData(@RequestBody PollutionData data) {
        try {
            System.out.println("🌐 REST API Received Pollution Data: " + data.airQualityIndex() + " AQI at " + data.intersectionId());
            
            // Convert to JSON and send to Kafka
            String jsonPayload = mapper.writeValueAsString(data);
            ProducerRecord<String, String> record = new ProducerRecord<>(
                    "sensor.pollution.raw", 
                    data.intersectionId(), 
                    jsonPayload
            );
            
            producer.send(record);
            return ResponseEntity.ok("Pollution data accepted and queued.");
            
        } catch (Exception e) {
            System.err.println("Server Error: " + e.getMessage());
            return ResponseEntity.internalServerError().body("Error processing data.");
        }
    }
}
package com.smartcity.traffic.dashboard;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

@Service
public class DashboardKafkaConsumer {

    private final SimpMessagingTemplate messagingTemplate;

    public DashboardKafkaConsumer(SimpMessagingTemplate messagingTemplate) {
        this.messagingTemplate = messagingTemplate;
    }

    @KafkaListener(topics = "sensor.flux.raw", groupId = "dashboard-ui-group")
    public void consumeTrafficData(String message) {
        messagingTemplate.convertAndSend("/topic/traffic", message);
    }

    @KafkaListener(topics = "sensor.pollution.raw", groupId = "dashboard-ui-pollution-group")
    public void consumePollutionData(String message) {
        messagingTemplate.convertAndSend("/topic/pollution", message);
    }
    // Listen for Environmental Alerts triggered by the Rules Engine
    @KafkaListener(topics = "environmental.alerts", groupId = "dashboard-ui-envalerts-group")
    public void consumeEnvironmentalAlerts(String message) {
        messagingTemplate.convertAndSend("/topic/envalerts", message);
    }
    
    // NEW: Listen for Camera Accident Events
    @KafkaListener(topics = "sensor.camera.events", groupId = "dashboard-ui-camera-group")
    public void consumeCameraData(String message) {
        messagingTemplate.convertAndSend("/topic/alerts", message);
    }
    
    // NEW: Listen for Noise Data
    @KafkaListener(topics = "sensor.noise.raw", groupId = "dashboard-ui-noise-group")
    public void consumeNoiseData(String message) {
        messagingTemplate.convertAndSend("/topic/noise", message);
    }

    // NEW: Listen for algorithmic decisions and forward to the frontend
    @KafkaListener(topics = "actuator.commands", groupId = "dashboard-ui-actuator-group")
    public void consumeActuatorCommands(ConsumerRecord<String, String> record) {
        // Format it as JSON so the browser can parse it easily
        String json = String.format("{\"intersectionId\":\"%s\",\"command\":\"%s\"}", record.key(), record.value());
        messagingTemplate.convertAndSend("/topic/decisions", json);
    }
}
package com.smartcity.traffic.infrastructure.persistence;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "sensor_telemetry")
public class SensorTelemetryEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "intersection_id", nullable = false)
    private String intersectionId;

    @Column(name = "metric_value", nullable = false)
    private int metricValue;

    @Column(name = "recorded_at", nullable = false)
    private Instant recordedAt;

    // Constructors
    public SensorTelemetryEntity() {}

    public SensorTelemetryEntity(String intersectionId, int metricValue, Instant recordedAt) {
        this.intersectionId = intersectionId;
        this.metricValue = metricValue;
        this.recordedAt = recordedAt;
    }

    // Getters and Setters omitted for brevity but required by JPA
    public String getIntersectionId() { return intersectionId; }
    public void setIntersectionId(String intersectionId) { this.intersectionId = intersectionId; }
    public int getMetricValue() { return metricValue; }
    public void setMetricValue(int metricValue) { this.metricValue = metricValue; }
    public Instant getRecordedAt() { return recordedAt; }
    public void setRecordedAt(Instant recordedAt) { this.recordedAt = recordedAt; }
}
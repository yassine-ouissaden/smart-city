package com.smartcity.traffic.domain.entity;

import java.time.Instant;

/**
 * Represents a reading from an environmental pollution monitor.
 */
public record PollutionData(
        String sensorId,
        String intersectionId,
        double airQualityIndex, // e.g., PM2.5 or NO2 levels
        Instant timestamp
) {
}
package com.smartcity.traffic.domain.entity;

import java.time.Instant;

/**
 * Represents a reading from a vehicle flux sensor (vehicles per minute).
 */
public record VehicleFlux(
        String sensorId,
        Intersection intersection,
        int vehiclesPerMinute,
        Instant timestamp
) {
}
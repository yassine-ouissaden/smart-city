package com.smartcity.traffic.domain.entity;

/**
 * Represents a physical intersection in the smart city.
 */
public record Intersection(
        String id,
        String name,
        double latitude,
        double longitude,
        String zoneType // e.g., "COMMERCIAL", "RESIDENTIAL", "INDUSTRIAL"
) {
}
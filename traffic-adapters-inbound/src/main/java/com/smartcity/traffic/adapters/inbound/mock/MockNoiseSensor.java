package com.smartcity.traffic.adapters.inbound.mock;

import java.io.PrintWriter;
import java.net.Socket;
import java.util.Random;

public class MockNoiseSensor {
    public static void main(String[] args) {
        System.out.println("Starting Mock Noise Sensor (TCP Client)...");
        String intersections[] = {"INT-RABAT-001", "INT-RABAT-002", "INT-RABAT-003"};
        Random random = new Random();

        // Connect to the TCP Server
        try (Socket socket = new Socket("localhost", 9090);
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {

            while (true) {
                for (String id : intersections) {
                    // Generate a random noise level (50dB is normal city hum, 100dB is very loud)
                    int decibels = 50 + random.nextInt(50);
                    String payload = String.format("{\"intersectionId\":\"%s\",\"decibels\":%d}", id, decibels);
                    
                    // Send raw string over the TCP pipe
                    out.println(payload);
                }
                // Send data every 3 seconds
                Thread.sleep(3000);
            }
        } catch (Exception e) {
            System.err.println("TCP Connection failed. Is the TcpNoiseAdapterServer running on port 9090?");
        }
    }
}
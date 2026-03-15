package com.smartcity.traffic.adapters.inbound.rest;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class InboundRestServer {
    public static void main(String[] args) {
        // We run this server on port 8082 so it doesn't conflict with our dashboard (8080)
        System.setProperty("server.port", "8082"); 
        SpringApplication.run(InboundRestServer.class, args);
    }
}
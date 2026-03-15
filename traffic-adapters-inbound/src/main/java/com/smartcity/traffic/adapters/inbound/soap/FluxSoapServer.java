package com.smartcity.traffic.adapters.inbound.soap;

import jakarta.xml.ws.Endpoint;

public class FluxSoapServer {
    public static void main(String[] args) {
        String url = "http://localhost:8083/ws/flux";
        System.out.println("Starting JAX-WS SOAP Server on " + url + "...");
        Endpoint.publish(url, new FluxWebServiceImpl());
        System.out.println("✅ SOAP Server is running and listening for vehicle flux sensors!");
    }
}
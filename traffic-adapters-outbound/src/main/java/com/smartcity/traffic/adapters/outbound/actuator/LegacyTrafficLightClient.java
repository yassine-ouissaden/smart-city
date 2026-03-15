package com.smartcity.traffic.adapters.outbound.actuator;

import org.apache.axis.client.Call;
import org.apache.axis.client.Service;

import javax.xml.namespace.QName;

public class LegacyTrafficLightClient {

    public void changeLightDuration(String intersectionId, int additionalGreenTimeSeconds) {
        System.out.println("--> Formatting JAX-RPC SOAP Envelope for " + intersectionId + "...");
        
        try {
            // Architecturally demonstrating legacy Apache Axis 1.4 usage
            Service service = new Service();
            Call call = (Call) service.createCall();
            
            // Mocking the endpoint of the physical street cabinet
            String mockEndpoint = "http://10.0.0.55:8080/axis/TrafficLightController";
            call.setTargetEndpointAddress(new java.net.URL(mockEndpoint));
            call.setOperationName(new QName("http://tempuri.org/", "ExtendGreenLight"));

            System.out.println("--> Executing RPC Call: ExtendGreenLight(" + additionalGreenTimeSeconds + "s)");
            
            // In a production environment, we would execute: call.invoke(new Object { additionalGreenTimeSeconds });
            // Since we lack the physical hardware, we simulate the successful response:
            System.out.println("--> ✅ SUCCESS: Physical traffic lights at " + intersectionId + " adjusted to clear congestion!\n");

        } catch (Exception e) {
            System.err.println("JAX-RPC Error: " + e.getMessage());
        }
    }
}
package com.smartcity.traffic.adapters.inbound.mock;

import com.smartcity.traffic.domain.rmi.CameraService;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.util.Random;

public class MockCameraRmiServer extends UnicastRemoteObject implements CameraService {

    protected MockCameraRmiServer() throws RemoteException {
        super();
    }

    @Override
    public boolean detectAccident(String intersectionId) throws RemoteException {
        // Simulate an AI computer vision model analyzing the video feed
        // There is a rare 3% chance it detects a vehicle collision
        boolean accident = new Random().nextInt(100) < 3;
        if (accident) {
            System.out.println("📷 Vehicle collision detected visually at " + intersectionId + "!");
        }
        return accident;
    }

    public static void main(String[] args) {
        try {
            // Start the RMI Registry on default port 1099
            Registry registry = LocateRegistry.createRegistry(1099);
            // Bind our camera service to the network
            registry.rebind("CameraService", new MockCameraRmiServer());
            System.out.println("📷 Java RMI Camera Server started on port 1099...");
        } catch (Exception e) {
            System.err.println("Camera Server failed to start.");
            e.printStackTrace();
        }
    }
}
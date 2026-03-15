package com.smartcity.traffic.domain.rmi;

import java.rmi.Remote;
import java.rmi.RemoteException;

/**
 * Remote interface for the Java RMI Camera Subsystem.
 */
public interface CameraService extends Remote {
    boolean detectAccident(String intersectionId) throws RemoteException;
}
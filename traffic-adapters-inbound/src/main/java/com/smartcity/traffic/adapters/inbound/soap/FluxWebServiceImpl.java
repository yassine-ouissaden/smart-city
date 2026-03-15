package com.smartcity.traffic.adapters.inbound.soap;

import jakarta.jws.WebMethod;
import jakarta.jws.WebParam;
import jakarta.jws.WebService;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.Properties;

@WebService(targetNamespace = "http://smartcity.com/flux")
public class FluxWebServiceImpl {

    private final Producer<String, String> producer;

    public FluxWebServiceImpl() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        this.producer = new KafkaProducer<>(props);
    }

    @WebMethod
    public void reportTrafficFlux(
            @WebParam(name = "sensorId") String sensorId,
            @WebParam(name = "intersectionId") String intersectionId,
            @WebParam(name = "flux") int flux,
            @WebParam(name = "light") String light,
            @WebParam(name = "timer") int timer) {

        System.out.println("📥 SOAP Server received flux: " + flux + " veh/min from " + sensorId);

        // Convert the incoming SOAP data to JSON for Kafka
        String jsonPayload = String.format(
                "{\"sensorId\":\"%s\",\"intersectionId\":\"%s\",\"flux\":%d,\"light\":\"%s\",\"timer\":%d,\"timestamp\":\"%s\"}",
                sensorId, intersectionId, flux, light, timer, Instant.now()
        );

        producer.send(new ProducerRecord<>("sensor.flux.raw", intersectionId, jsonPayload));
    }
}
package com.smartcity.traffic.dashboard;

import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.simp.config.MessageBrokerRegistry;
import org.springframework.web.socket.config.annotation.EnableWebSocketMessageBroker;
import org.springframework.web.socket.config.annotation.StompEndpointRegistry;
import org.springframework.web.socket.config.annotation.WebSocketMessageBrokerConfigurer;

@Configuration
@EnableWebSocketMessageBroker
public class WebSocketConfig implements WebSocketMessageBrokerConfigurer {

    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        // Expose the websocket endpoint and enable SockJS fallback
        registry.addEndpoint("/traffic-ws").setAllowedOriginPatterns("*").withSockJS(); //
    }

    @Override
    public void configureMessageBroker(MessageBrokerRegistry registry) {
        // Create an in-memory broker for broadcasting messages to the frontend
        registry.enableSimpleBroker("/topic"); //
        registry.setApplicationDestinationPrefixes("/app"); //
    }
}
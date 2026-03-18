package com.learn.apiservice.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.learn.apiservice.model.UserActivityEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class UserActivityProducer {

    private static final Logger log = LoggerFactory.getLogger(UserActivityProducer.class);
    private static final String TOPIC = "user-events";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public  UserActivityProducer(KafkaTemplate<String, String> kafkaTemplate,
                                 ObjectMapper objectMapper) {

        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    // send event to kafka
    public void sendEvent(UserActivityEvent event) {
        try {
            String message = objectMapper.writeValueAsString(event);
            kafkaTemplate.send(TOPIC, event.getUserId(), message);
            log.info("√ Event sent -> topic: [{}] | message: {}", TOPIC, message);
        } catch (Exception e) {
            log.error("X Failed to send event", e);
        }
    }

}

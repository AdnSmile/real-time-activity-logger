package com.learn.logprocessor.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.learn.logprocessor.model.ActivityLog;
import com.learn.logprocessor.repository.ActivityLogRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class ActivityLogConsumer {

    private static final Logger log = LoggerFactory.getLogger(ActivityLogConsumer.class);

    private final ActivityLogRepository repository;
    private final ObjectMapper objectMapper;

    public ActivityLogConsumer(ActivityLogRepository repository,
                               ObjectMapper objectMapper) {
        this.repository = repository;
        this.objectMapper = objectMapper;
    }

    // automatic pulling method every time new message saved to kafka topic
    @KafkaListener(topics = "user-events", groupId = "log-processor-group")
    public void consume(String message) {
        try {
            ActivityLog activityLog = objectMapper.readValue(message, ActivityLog.class); // convert JSON string -> Java object
            repository.save(activityLog);
            log.info("√ Event consumed and saved -> {}", activityLog);
        } catch (Exception e) {
            log.error("X Failed to consume message: {}", message, e);
            throw new RuntimeException(e);
        }
    }
}

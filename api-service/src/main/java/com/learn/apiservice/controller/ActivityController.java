package com.learn.apiservice.controller;

import com.learn.apiservice.model.UserActivityEvent;
import com.learn.apiservice.producer.UserActivityProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;

@RestController
@RequestMapping("/api/activity")
public class ActivityController {

    private final UserActivityProducer producer;

    public ActivityController(UserActivityProducer producer) {
        this.producer = producer;
    }

    @PostMapping
    public ResponseEntity<String> trackActivity(@RequestBody UserActivityEvent event) {
        event.setTimestamp(Instant.now().toString());
        producer.sendEvent(event);
        return ResponseEntity.ok("Event received!");
    }
}

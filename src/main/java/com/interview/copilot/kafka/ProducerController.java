package com.interview.copilot.kafka;

import jakarta.annotation.Resource;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ProducerController {
    @Resource
    private KafkaTemplate<String, String> kafkaTemplate;

    @GetMapping("/send")
    public String send() {
        for (int i = 0; i < 10; i++) {
            kafkaTemplate.send("bug-topic", "data-" + i);
        }
        return "Sent 10 messages";
    }
}

package com.example.kafka.service;

import com.example.kafka.model.Greeting;
import org.springframework.stereotype.Service;

@Service
public class ConsumerService {
    public void processOrder(Greeting greeting) {
        System.out.println("Processing order: " + greeting);
    }

    public void processOrderNotification(Greeting greeting) {
        System.out.println("Processing order notification: " + greeting);
    }
}

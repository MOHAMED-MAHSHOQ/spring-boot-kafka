package com.udemy.springbootkafka.controller;

import com.udemy.springbootkafka.model.OrderEvent;
import com.udemy.springbootkafka.producer.OrderProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderProducer producer;

    @PostMapping
    public ResponseEntity<String> createOrder(@RequestBody OrderEvent event) {
        if (event.getOrderId() == null) {
            event.setOrderId(UUID.randomUUID().toString());
        }
        producer.sendOrder(event);
        return ResponseEntity.ok("Order queued: " + event.getOrderId());
    }
}
package com.booking.kafkamessageordering.controller;

import com.booking.kafkamessageordering.message.OrderProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/order")
public class OrderEventController {

    @Autowired
    private OrderProducer publisher;

    @PostMapping("/{orderId}/publish")
    public ResponseEntity<String> publishOrder(@PathVariable String orderId) {
        publisher.processOrder(orderId);
        return new ResponseEntity<>("Order published", HttpStatus.OK);
    }
}

package com.yog.test.kafakaproducer.controller;

import com.yog.test.kafakaproducer.model.OrderEvent;
import com.yog.test.kafakaproducer.service.KafkaProducerService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/*
 * EventController: Exposes endpoints that accept JSON bodies conforming to OrderEvent.
 * The controller delegates to KafkaProducerService to publish Avro-serialized events.
 */
@RestController
@RequestMapping("/api/events")
public class EventController {

    private final KafkaProducerService producerService;

    public EventController(KafkaProducerService producerService) {
        this.producerService = producerService;
    }

    // POST /api/events/publish-new-order
    // Accepts JSON -> deserialized by Spring into generated OrderEvent class
    @PostMapping("/publish-new-order")
    public ResponseEntity<String> publishNewOrder(@RequestBody OrderEvent order) {
        producerService.sendNewOrderEvent(order); // publish to new_orders_topic
        return ResponseEntity.ok("New Order event published for Order ID: " + order.getOrderId());
    }

    // POST /api/events/publish-update
    @PostMapping("/publish-update")
    public ResponseEntity<String> publishUpdate(@RequestBody OrderEvent order) {
        producerService.sendProcessingUpdateEvent(order);
        return ResponseEntity.ok("Update event published for Order ID: " + order.getOrderId());
    }

    // POST /api/events/publish-shipped
    @PostMapping("/publish-shipped")
    public ResponseEntity<String> publishShipped(@RequestBody OrderEvent order) {
        producerService.sendShippedOrderEvent(order);
        return ResponseEntity.ok("Shipped event published for Order ID: " + order.getOrderId());
    }
}

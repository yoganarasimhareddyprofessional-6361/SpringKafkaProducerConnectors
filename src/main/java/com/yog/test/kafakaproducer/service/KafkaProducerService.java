package com.yog.test.kafakaproducer.service;

import com.yog.test.kafakaproducer.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * KafkaProducerService: handles sending OrderEvent messages to Kafka.
 * Uses transactional KafkaTemplate to ensure atomic writes.
 */
@Service
public class KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Value("${app.kafka.topic.new-orders}")
    private String newOrdersTopic;

    @Value("${app.kafka.topic.processing-updates}")
    private String processingUpdatesTopic;

    @Value("${app.kafka.topic.shipped-orders}")
    private String shippedOrdersTopic;

    /**
     * Send a new order event to Kafka within a transaction.
     */
    public void sendNewOrderEvent(OrderEvent order) {
        log.info("Producing New Order event: {}", order);

        kafkaTemplate.executeInTransaction(t -> {
            t.send(newOrdersTopic, String.valueOf(order.getOrderId()), order);
            return true;
        });
    }

    /**
     * Send a processing update event for the order.
     */
    public void sendProcessingUpdateEvent(OrderEvent order) {
        log.info("Producing Processing Update event: {}", order);

        kafkaTemplate.executeInTransaction(t -> {
            t.send(processingUpdatesTopic, String.valueOf(order.getOrderId()), order);
            return true;
        });
    }

    /**
     * Send a shipped order event.
     */
    public void sendShippedOrderEvent(OrderEvent order) {
        log.info("Producing Shipped Order event: {}", order);

        kafkaTemplate.executeInTransaction(t -> {
            t.send(shippedOrdersTopic, String.valueOf(order.getOrderId()), order);
            return true;
        });
    }
}

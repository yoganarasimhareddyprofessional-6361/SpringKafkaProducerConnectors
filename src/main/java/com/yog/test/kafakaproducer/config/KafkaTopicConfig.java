package com.yog.test.kafakaproducer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Value("${app.kafka.topic.new-orders}")
    private String newOrdersTopic;

    @Value("${app.kafka.topic.processing-updates}")
    private String processingUpdatesTopic;

    @Value("${app.kafka.topic.shipped-orders}")
    private String shippedOrdersTopic;

    // Defines and creates the 'new_orders_topic'
    @Bean
    public NewTopic newOrdersTopic() {
        return TopicBuilder.name(newOrdersTopic)
                .partitions(3) // Example partition count
                .replicas(1)   // Example replication factor (1 for local host)
                .build();
    }

    // Defines and creates the 'processing_updates_topic'
    @Bean
    public NewTopic processingUpdatesTopic() {
        return TopicBuilder.name(processingUpdatesTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    // Defines and creates the 'shipped_orders_topic'
    @Bean
    public NewTopic shippedOrdersTopic() {
        return TopicBuilder.name(shippedOrdersTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}

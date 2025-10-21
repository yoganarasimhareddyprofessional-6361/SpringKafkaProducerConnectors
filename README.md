# 🧩Enhancements

## 📌Add Kafka Connect for external DB integrations.

https://github.com/yoganarasimhareddyprofessional-6361/SpringKafkaProducerConnectors

https://github.com/yoganarasimhareddyprofessional-6361/SpringKafkaConsumerConnectors

## **📊 Architecture Overview**

```
+----------------+       +-------------------+       +----------------+
|                |       |                   |       |                |
| Spring Boot    |       | Kafka Broker      |       | MySQL          |
| Producer App   | ----> | (Topics:          | ----> | (Sink DB via   |
|                |       | new_orders_topic, |       | JDBC Connector)|
| (Transactional |       | processing_updates|       |                |
|  Producer)     |       | _topic, shipped_  |       |                |
|                |       | _orders_topic)    |       |                |
+----------------+       +-------------------+       +----------------+
          ^
          |
          | KafkaTemplate.send() (executeInTransaction)
          |
          v
+----------------+
| Business logic |
| Consumer App   |
| (Optional)     |
| logging,       |
| transformations|
+----------------+

```

---

## **1️⃣ What is Kafka Connect?**

Kafka Connect is a framework provided by Kafka to **stream data between Kafka topics and external systems** (like databases, cloud storage, Elasticsearch, etc.) **without writing custom producer/consumer code**.

It has **two main types of connectors**:

- **Source Connectors** → Read data from an external system (e.g., MySQL, Postgres) and push into Kafka topics.
- **Sink Connectors** → Take data from Kafka topics and push to an external system.

---

## **2️⃣ Why do we need Kafka Connect for DB integration?**

1. **No custom code for DB syncing**

   Instead of writing a consumer that reads Kafka events and inserts into DB manually, Kafka Connect can automatically write data to MySQL/Postgres.

2. **Built-in fault tolerance & scaling**

   Kafka Connect handles retries, offsets, and batching efficiently. Scaling up is easier than managing multiple consumer threads.

3. **Schema management & compatibility**

   Connectors like the JDBC Sink connector can automatically create tables based on Kafka topic schema or handle Avro/JSON schemas.

4. **Improved reliability**
    - Transactions handled at Kafka level → exactly-once delivery possible.
    - Handles restarts and failures without losing messages.

---

## **INSTALLATION OF KAFKA CONNECTOR**

## **Download JDBC Connector manually**

1. Go to the Confluent Hub page for the JDBC connector:

   https://www.confluent.io/hub/confluentinc/kafka-connect-jdbc

2. Download the ZIP for the latest version.
3. Unzip it into a folder, e.g.:

```bash
mkdir -p /usr/local/share/kafka-connect-jdbc
unzip kafka-connect-jdbc-<version>.zip -d /usr/local/share/kafka-connect-jdbc

```

4. download mysqlJDBC driver and place it under “/usr/local/share/kafka-connect-jdbc/confluentinc-kafka-connect-jdbc-10.8.4”

```java
cp <jarpath>/mysql-connector-j-9.4.0.jar /usr/local/share/kafka-connect-jdbc/confluentinc-kafka-connect-jdbc-10.8.4
```

5. Sync ur producer converter to connector converter

```java
key.converter=io.confluent.connect.avro.AvroConverter
key.converter.schema.registry.url=http://localhost:8081
value.converter=io.confluent.connect.avro.AvroConverter
value.converter.schema.registry.url=http://localhost:8081

```

1. Update your `connect-standalone.properties` file:

```
plugin.path=/usr/local/share/kafka-connect-jdbc

run below cmd to start ur connector 

bin/connect-standalone etc/kafka/connect-standalone.properties etc/kafka/mysql-sink-connector.properties
```

**7. create a [mysql-sink-connector.properties](http://mysql-sink-connector.properties) and place it under <path>/kafka/confluent-8.0.1/etc/kafka**

```java
name=mysql-sink-connector
connector.class=io.confluent.connect.jdbc.JdbcSinkConnector
tasks.max=1
topics=new_orders_topic,processing_updates_topic,shipped_orders_topic

# MySQL connection
connection.url=jdbc:mysql://localhost:3306/springjpakafkaconsumer?useSSL=false&allowPublicKeyRetrieval=true&serverTimeZone=UTC
connection.user=root
connection.password=Meow@123456
insert.mode=upsert
pk.mode=record_key
pk.fields=orderId

# Converters
# Key and value converters (plain JSON without schema)
key.converter=io.confluent.connect.avro.AvroConverter
key.converter.schema.registry.url=http://localhost:8081
value.converter=io.confluent.connect.avro.AvroConverter
value.converter.schema.registry.url=http://localhost:8081
# Error handling
errors.tolerance=all
errors.log.enable=true
errors.deadletterqueue.topic.name=dlq-mysql-sink
errors.deadletterqueue.topic.replication.factor=1
errors.deadletterqueue.context.headers.enable=true

```

1. Restart connector.

---

**3️⃣ How it improves over your current consumer-based DB writes**

Currently, in your consumer you might be doing something like:

```java
public void listenProcessingUpdates(OrderEvent event) {
    OrderEntity entity = convertEventToEntity(event);
    orderRepository.save(entity);
}
```

Problems with this approach:

- You need to manage DB transactions.
- Scaling consumers can lead to duplicate writes unless you handle offsets carefully.
- Failure handling and retry logic is manual.

**With Kafka Connect JDBC Sink connector:**

- Kafka Connect automatically reads from `processing_updates_topic` and writes to MySQL.
- Supports batching, exactly-once, and retries out of the box.
- No need to modify consumer logic for DB writes (unless you want to add additional business logic).
- NOW SERVICE LAYER :

```java
package com.yog.test.kafkaconsumerapplication.service;

import com.yog.test.kafakaproducer.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * KafkaConsumerService listens to Kafka topics.
 * DB writes are handled via Kafka Connect, not here.
 */
@Service
public class KafkaConsumerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);

    // Listener for new order events
    @KafkaListener(topics = "new_orders_topic", groupId = "order-consumer-group")
    public void listenNewOrders(OrderEvent event) {
        log.info("Received New Order Event: {}", event);
        // Perform any business logic here (validations, notifications)
        processEvent(event);
    }

    // Listener for processing updates
    @KafkaListener(topics = "processing_updates_topic", groupId = "order-consumer-group")
    public void listenProcessingUpdates(OrderEvent event) {
        log.info("Received Processing Update Event: {}", event);
        processEvent(event);
    }

    // Listener for shipped orders
    @KafkaListener(topics = "shipped_orders_topic", groupId = "order-consumer-group")
    public void listenShippedOrders(OrderEvent event) {
        log.info("Received Shipped Order Event: {}", event);
        processEvent(event);
    }

    // Common business logic for all events
    private void processEvent(OrderEvent event) {
        // Example: trigger downstream services, send notifications, etc.
        log.debug("Processing event for orderId: {}", event.getOrderId());
        // DB write removed → Kafka Connect handles persistence
    }
}

```

---

## **4️⃣ What changes on the code side**

If you **use Kafka Connect for DB writes**:

- **Your consumer no longer needs to save to DB**.
- You still might keep the consumer if you want **real-time business logic or event transformations**, but the DB insert logic is removed.
- You just configure Kafka Connect with a JSON/Avro deserializer that matches your topic schema.

Example `JDBC Sink Connector` config:

```json
name=mysql-sink-connector
connector.class=io.confluent.connect.jdbc.JdbcSinkConnector
tasks.max=1
topics=new_orders_topic,processing_updates_topic,shipped_orders_topic

# MySQL connection
connection.url=jdbc:mysql://localhost:3306/springjpakafkaconsumer?useSSL=false&allowPublicKeyRetrieval=true&serverTimeZone=UTC
connection.user=root
connection.password=Meow@123456
insert.mode=upsert
pk.mode=record_key
pk.fields=orderId

# Converters
# Key and value converters (plain JSON without schema)
key.converter=io.confluent.connect.avro.AvroConverter
key.converter.schema.registry.url=http://localhost:8081
value.converter=io.confluent.connect.avro.AvroConverter
value.converter.schema.registry.url=http://localhost:8081
# Error handling
errors.tolerance=all
errors.log.enable=true
errors.deadletterqueue.topic.name=dlq-mysql-sink
errors.deadletterqueue.topic.replication.factor=1
errors.deadletterqueue.context.headers.enable=true

ON DB : (create same for other 2 topics)

CREATE TABLE springjpakafkaconsumer.processing_updates_topic (
    orderId VARCHAR(255) NOT NULL,  -- Change TEXT to VARCHAR(255)
    customerName TEXT NOT NULL,
    product TEXT NOT NULL,
    quantity INT NOT NULL,
    price DOUBLE NOT NULL,
    status TEXT NOT NULL,
    address TEXT NOT NULL,
    timestamp TEXT NOT NULL,
    PRIMARY KEY(orderId)
);
```

- `insert.mode=insert` → just inserts new rows (you can change to `upsert` if you have a key).
- No code changes in Spring Boot app for DB inserts.

---

### ✅ **Summary**

| Aspect | Current Consumer Approach | Kafka Connect Approach |
| --- | --- | --- |
| DB Writes | Manual `repository.save()` | Auto via connector |
| Fault tolerance | Manual retries | Built-in with exactly-once support |
| Scaling | Manual partition assignment | Connector scales automatically |
| Code complexity | Higher | Minimal (config only) |
| Schema Handling | Manual conversion | Auto via Avro/JSON/DDL |
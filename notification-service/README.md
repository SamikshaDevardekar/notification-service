# Notification Service (`notification-service`)

A Spring Boot **4.2.1** (Java 21) microservice that consumes order lifecycle events from **Apache Kafka** and logs formatted customer notifications whenever orders are created, updated, or cancelled.

This service is designed to open and run **independently** in its own IntelliJ IDEA window alongside `order-service`.

---

## Architecture

```mermaid
flowchart LR
    OrderService["Order Service\n:8080"] -->|Publish JSON\nkey = orderId| Kafka["Apache Kafka :9092\ntopic: order-events (3 partitions)"]
    Kafka -->|Consumer Group:\nnotification-service-group| Consumer["OrderEventConsumer\n(@KafkaListener)"]
    Consumer -->|Dispatch| Service["NotificationServiceImpl\n(Logs Notification)"]
    KafkaUI["Kafka UI :8090"] -.->|Inspect Offsets & Lag| Kafka
```

---

## Tech Stack
- **Java 21** & **Spring Boot 4.2.1**
- **Spring Web MVC** (runs on port `8081`)
- **Spring for Apache Kafka 4** (`spring-boot-starter-kafka`)
- **`ErrorHandlingDeserializer` + `JacksonJsonDeserializer`** (Jackson 3)
- **Lombok** & **Maven** (with Maven Wrapper `mvnw` / `mvnw.cmd`)
- **Test dependencies:** `spring-boot-starter-webmvc-test`, `spring-boot-starter-kafka-test`

---

## Package Structure

```text
notification/notification-service/
├── pom.xml
├── mvnw / mvnw.cmd
└── src/main/
    ├── java/order/management/notification/
    │   ├── NotificationServiceApplication.java
    │   ├── event/
    │   │   ├── OrderEvent.java             # Independent event contract owned by this service
    │   │   ├── OrderEventType.java         # ORDER_CREATED, ORDER_STATUS_UPDATED, ORDER_CANCELLED
    │   │   └── OrderStatus.java            # CREATED, CONFIRMED, SHIPPED, DELIVERED, CANCELLED
    │   ├── kafka/
    │   │   └── OrderEventConsumer.java     # @KafkaListener reading payload + Kafka metadata headers
    │   └── service/
    │       ├── NotificationService.java
    │       └── NotificationServiceImpl.java # Logs formatted notifications per event type
    └── resources/
        └── application.properties
```

---

## Prerequisites
- **JDK 21** installed
- **Docker Desktop** running with `oms-kafka` healthy (and `order-service` to trigger real events)

---

## 1. Start Infrastructure (Docker Compose)
From the root `ProjectUsingKafka/` folder:

```powershell
cd C:\Users\Samiksha\Documents\ProjectUsingKafka
docker compose up -d
docker compose ps
```

Wait until `oms-kafka` shows **`(healthy)`** on port `9092`.

---

## 2. Run Notification Service

### Option A — IntelliJ IDEA
1. **File → Open** → select `notification/notification-service`.
2. Ensure Project SDK is set to **JDK 21**.
3. Reload Maven projects if prompted.
4. Run `NotificationServiceApplication`.

### Option B — PowerShell (Maven Wrapper)
```powershell
cd C:\Users\Samiksha\Documents\ProjectUsingKafka\notification\notification-service
.\mvnw.cmd spring-boot:run
```

Service starts on **`http://localhost:8081`**.

---

## Configuration Summary
Key properties in `src/main/resources/application.properties`:

| Property | Value | Purpose |
|---|---|---|
| `server.port` | `8081` | HTTP port (distinct from `order-service` `8080`) |
| `spring.kafka.bootstrap-servers` | `localhost:9092` | Host Kafka listener |
| `spring.kafka.consumer.group-id` | `notification-service-group` | Consumer group for offset tracking & scaling |
| `spring.kafka.consumer.auto-offset-reset` | `earliest` | Reads from offset `0` if group has no committed offset |
| `spring.kafka.consumer.key-deserializer` | `StringDeserializer` | Reads `orderId` message key |
| `spring.kafka.consumer.value-deserializer` | `ErrorHandlingDeserializer` | Catches bad ("poison pill") messages safely |
| `spring.kafka.consumer.properties[spring.deserializer.value.delegate.class]` | `JacksonJsonDeserializer` | Jackson 3 JSON deserializer (Spring Kafka 4) |
| `spring.kafka.consumer.properties[spring.json.use.type.headers]` | `false` | Ignores producer class headers (decoupled services) |
| `spring.kafka.consumer.properties[spring.json.value.default.type]` | `order.management.notification.event.OrderEvent` | Target local event class |
| `spring.kafka.consumer.properties[spring.json.trusted.packages]` | `order.management.notification.event` | Restricts allowed deserialization packages |
| `app.kafka.topics.order-events` | `order-events` | Topic subscribed by `@KafkaListener` |

---

## Kafka Consumer Design & Concepts

- **`@KafkaListener`:** Continuously polls `order-events`, deserializes JSON into `OrderEvent`, and extracts metadata headers:
  - `KafkaHeaders.RECEIVED_TOPIC`
  - `KafkaHeaders.RECEIVED_PARTITION`
  - `KafkaHeaders.OFFSET`
  - `KafkaHeaders.RECEIVED_KEY` (`required = false` for safety)
- **Consumer Group (`notification-service-group`):**
  - Kafka tracks committed offsets per `(topic, partition, group-id)`.
  - Running multiple instances with the **same** `group-id` splits the 3 partitions among them (each event is processed once by the group).
  - Running another microservice with a **different** `group-id` gives it an independent copy of every event.
- **Decoupled Event Contract:** This service defines its own `OrderEvent` record instead of sharing Java classes with `order-service`.
- **Poison-Pill Protection (`ErrorHandlingDeserializer`):** If a non-JSON or malformed record exists in a partition, `ErrorHandlingDeserializer` delegates the error to `DefaultErrorHandler` instead of crash-looping forever on the same offset.

---

## Expected `OrderEvent` JSON Format

```json
{
  "eventId": "e9c1b5f0-8a32-4c2b-9e6d-123456789abc",
  "eventType": "ORDER_CREATED",
  "orderId": "4f8d2a1c-7b65-4e90-a123-abcdef012345",
  "customerName": "Rohan Verma",
  "customerEmail": "rohan@example.com",
  "productName": "Wireless Mouse",
  "quantity": 2,
  "totalAmount": 1598.00,
  "previousStatus": null,
  "currentStatus": "CREATED",
  "occurredAt": "2026-12-24T10:30:00Z"
}
```

### Sample Log Output
```text
Consumed Kafka event: topic=order-events, partition=1, offset=0, key=4f8d2a1c-..., eventType=ORDER_CREATED, eventId=e9c1b5f0-...
[NOTIFICATION -> rohan@example.com] Dear Rohan Verma, your order 4f8d2a1c-... for 2 x 'Wireless Mouse' (Total: 1598.00) has been placed! Status: CREATED
```

---

## End-to-End Verification

With `oms-postgres`, `oms-kafka`, `order-service` (`8080`), and `notification-service` (`8081`) all running:

```powershell
# 1. Create an order
$order = Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/api/v1/orders" `
  -ContentType "application/json" `
  -Body '{"customerName":"Rohan Verma","customerEmail":"rohan@example.com","productName":"Wireless Mouse","quantity":2,"unitPrice":799.00}'

# 2. Update status (CREATED -> CONFIRMED)
Invoke-RestMethod -Method Patch `
  -Uri "http://localhost:8080/api/v1/orders/$($order.id)/status" `
  -ContentType "application/json" `
  -Body '{"status":"CONFIRMED"}'

# 3. Cancel order (CONFIRMED -> CANCELLED)
Invoke-RestMethod -Method Delete -Uri "http://localhost:8080/api/v1/orders/$($order.id)"
```

All three notifications appear in the `notification-service` console in order, from the **same partition**, with consecutive offsets.

### Inspect Consumer Group Offsets & Lag
```powershell
docker exec -it oms-kafka /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 `
  --describe `
  --group notification-service-group
```

You can also view consumer group offsets and lag in **Kafka UI** at http://localhost:8090 → **Consumers** → `notification-service-group`.

---

## Troubleshooting
- **Repeated `Connection to node -1 (localhost/127.0.0.1:9092) could not be established`:** Kafka is not running. Start Docker Desktop and run `docker compose up -d` from `ProjectUsingKafka/`.
- **`StreamReadException: Unrecognized token '...'` / `DeserializationException`:** A plain-text or malformed message exists in `order-events`. `ErrorHandlingDeserializer` skips it safely; valid JSON events published by `order-service` continue to process normally.
- **Port `8081` already in use:** Change `server.port` in `application.properties` or stop the conflicting process.
- **JDK mismatch in IntelliJ:** Set **File → Project Structure → SDK** to **JDK 21**.

---

## Planned Enhancements
- **Phase 5:** Retry with exponential backoff, Dead Letter Topic (`order-events.DLT`), and idempotent consumer tracking (deduplication by `eventId`).
- **Phase 6:** Unit and Kafka integration tests (`@EmbeddedKafka`).

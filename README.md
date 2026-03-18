# Real-Time Activity Logger

A real-world implementation of **Real-Time Activity Logger** using Apache Kafka and Spring Boot. Built to understand core Kafka concepts in practice, from basic Producer/Consumer patterns to Dead Letter Queue and Retry Mechanism.

---

## Architecture

```
User HTTP Request
       ↓
[api-service]  →  Kafka Topic "user-events"  →  [log-processor]  →  Database
   (Producer)                                     (Consumer)
```

These two services **do not know each other** — they only communicate through Kafka. This is what we call **decoupling**.

---

## Project Structure

```
real-time-activity-logger/
├── api-service/          → Spring Boot service that receives HTTP requests and produces to Kafka
└── log-processor/        → Spring Boot service that consumes from Kafka and saves to database
```

---

## Tech Stack

| Technology | Version | Purpose |
|---|---|---|
| Java | 21 | Programming language |
| Spring Boot | 3.5.x | Framework |
| Apache Kafka | 3.9.x | Message broker |
| Spring for Apache Kafka | 3.3.x | Kafka integration with Spring |
| Spring Data JPA | - | ORM for database |
| H2 Database | - | In-memory database (development) |
| Docker | - | Running Kafka |

---

## Prerequisites

Make sure the following are installed:
- Java 21
- Maven
- Docker & Docker Compose

---

## Setup & Running the Project

### 1. Start Kafka

This project uses Docker Compose from [conduktor/kafka-beginners-course](https://github.com/conduktor/kafka-beginners-course). Clone the repository and run the Docker Compose file inside the `conduktor-platform` folder.

```bash
git clone https://github.com/conduktor/kafka-beginners-course.git
cd kafka-beginners-course/conduktor-platform
docker-compose up -d
```

Make sure Kafka is running on port `9092` and Conduktor UI is accessible at `http://localhost:8080`.

### 2. Create Kafka Topics

Create the following two topics in Kafka via Conduktor UI at `http://localhost:8080`:

```
user-events       → main topic for activity events
user-events-dlq   → topic for messages that failed to be processed
```

### 3. Run api-service

```bash
cd api-service
mvn spring-boot:run
```

Service runs at `http://localhost:8081`

### 4. Run log-processor

```bash
cd log-processor
mvn spring-boot:run
```

Service runs at `http://localhost:8082`

---

## Usage

### Send an Activity Event

```bash
curl -X POST http://localhost:8080/api/activity \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "user-123",
    "action": "LOGIN",
    "metadata": "Chrome/Windows"
  }'
```

Response:

```
Event received!
```

### Check Data in H2 Console

Open browser and access `http://localhost:8082/h2-console`

- JDBC URL: `jdbc:h2:mem:logdb`
- Username: `sa`
- Password: (empty)

Then run this query:

```sql
SELECT * FROM ACTIVITY_LOGS;
```

---

## Concepts Learned

### 1. Producer & Consumer

**Producer** is a service that sends messages to a Kafka topic. **Consumer** is a service that reads messages from a Kafka topic.

```
[api-service / Producer]  →  Kafka  →  [log-processor / Consumer]
```

In this project:
- `api-service` acts as a **Producer** — it sends events to the `user-events` topic on every incoming HTTP request
- `log-processor` acts as a **Consumer** — it listens to the `user-events` topic and saves the data to the database

### 2. Decoupling & Async Processing

Without Kafka (synchronous):

```
User request → Save log to DB → Return response
                     ↑
             user waits for this to complete!
```

With Kafka (asynchronous):

```
User request → Send to Kafka → Return response (immediately!)
                   ↓
            (in the background)
                   ↓
            log-processor saves to DB
```

The user gets a response faster because the logging process does not block the main flow. This is the primary reason Kafka is used in production.

### 3. Topic & Partition

**Topic** is a named channel where messages are stored. Think of it like a folder that contains a collection of related messages.

**Partition** is a subdivision of a topic. A topic can be split into multiple partitions to enable parallel processing.

```
Topic "user-events"
├── Partition 0: [offset 0] [offset 1] [offset 2] ...
└── Partition 1: [offset 0] [offset 1] [offset 2] ...
```

### 4. Offset

Offset is the **unique sequential number** of each message within a partition. Kafka tracks the last offset read by each consumer group — this is called the **committed offset**.

```
Partition 0:
[offset 0] → user-1 LOGIN
[offset 1] → user-2 CLICK
[offset 2] → user-3 LOGOUT  ← committed offset (already read)
[offset 3] → user-1 PURCHASE ← not yet read
```

If a consumer restarts, it continues from the committed offset — no need to re-read from the beginning.

### 5. Consumer Group

A Consumer Group is a group of consumers that work together to process messages from the same topic.

```
Topic "user-events" — 2 Partitions:

Partition 0 → Consumer 1
Partition 1 → Consumer 2

Both belong to "log-processor-group"
```

Key rules:
- Each partition can only be consumed by **one consumer** within a group
- The number of active consumers cannot exceed the number of partitions
- Kafka automatically performs **rebalancing** when a consumer joins or leaves the group

### 6. Dead Letter Queue (DLQ)

DLQ is a dedicated topic for storing messages that **failed to be processed** after all retries are exhausted.

```
Topic "user-events"
       ↓
[log-processor] → fails to process (malformed JSON, etc.)
       ↓
Topic "user-events-dlq" ← failed message is stored here
       ↓
Developers can investigate at any time
```

Without DLQ there are two bad options:
- Skip the message → data is lost silently
- Retry forever → consumer gets stuck, other messages are not processed

DLQ solves both of these problems.

### 7. Retry Mechanism

Before a message is sent to the DLQ, the consumer is given a chance to **retry** several times. This is important because some errors are temporary (network hiccup, database temporarily unavailable).

This project uses `FixedBackOff(2000L, 3L)`:

```
message arrives → error
      ↓
retry 1 (wait 2 seconds) → error
      ↓
retry 2 (wait 2 seconds) → error
      ↓
retry 3 (wait 2 seconds) → error
      ↓
send to user-events-dlq
```

Implemented using `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` from Spring Kafka.

---

## Kafka Configuration

### api-service (Producer)

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
```

### log-processor (Consumer)

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: log-processor-group
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
```

`auto-offset-reset: earliest` means the consumer will start reading from the earliest message if it has never read this topic before.

---

## When Should You Use Kafka?

| Condition | Use Kafka? |
|---|---|
| Very high traffic | ✅ Yes |
| One event needs to be processed by multiple services | ✅ Yes |
| Processing can be async (not strictly real-time) | ✅ Yes |
| Need a buffer during traffic spikes | ✅ Yes |
| Small application with low traffic | ❌ Not necessary |
| Synchronous response required | ❌ Not suitable |

---

## Real World Use Cases

- **E-Commerce** — Order processing triggers multiple downstream services in parallel (email, stock, seller notification)
- **Banking** — Real-time fraud detection from millions of transactions per minute
- **Ride-hailing** — Driver location updates sent to multiple services simultaneously
- **Social Media** — Feed updates, notifications, and image processing run in parallel when a user posts
- **Analytics** — Async user behavior tracking without affecting the main flow (this project!)

---

## References

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spring for Apache Kafka](https://spring.io/projects/spring-kafka)
- [Conduktor Kafka Beginners Course](https://github.com/conduktor/kafka-beginners-course)

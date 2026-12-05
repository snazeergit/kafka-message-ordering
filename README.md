# Kafka Message Ordering

A Spring Boot service that accepts order events over HTTP, publishes them to Kafka, and consumes them with a Kafka listener.

Please read the [EXECUTION_STRATEGY.md](EXECUTION_STRATEGY.md) for clear understanding.

## Requirements

- Java 17 or later
- Maven
- Docker (for the local Kafka broker and optional Kafka UI)

## 1. Start Kafka locally

Create a Docker network and start a single-node Kafka broker in KRaft mode:

```bash
    docker network create kafka-net
    
    docker run -d --rm --name kafka \
      --network kafka-net \
      -p 19092:19092 \
      -e KAFKA_NODE_ID=1 \
      -e KAFKA_PROCESS_ROLES=broker,controller \
      -e KAFKA_LISTENERS=DOCKER://:9092,CONTROLLER://:9093,HOST://:19092 \
      -e KAFKA_ADVERTISED_LISTENERS=DOCKER://kafka:9092,HOST://localhost:19092 \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=DOCKER:PLAINTEXT,CONTROLLER:PLAINTEXT,HOST:PLAINTEXT \
      -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
      -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093 \
      -e KAFKA_INTER_BROKER_LISTENER_NAME=DOCKER \
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
      apache/kafka:4.4.0
    
    docker run -d --rm --name kafka-ui \
      --network kafka-net \
      -p 8081:8080 \
      -e KAFKA_CLUSTERS_0_NAME=local \
      -e KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=kafka:9092 \
      provectuslabs/kafka-ui:latest
```

Open [http://localhost:8081](http://localhost:8081) and select the `local` cluster to inspect topics and messages.

## 2. Build and run the service

```bash
  mvn spring-boot:run
```
The Kafka topic defaults to `orders-topic`. The application creates it with three partitions and replication factor one. Override the topic with the `spring.kafka.topic.name` property if needed.

## 3. Publish an order

```bash
  curl --request POST 'http://localhost:8080/api/v1/order/100/publish' 
```

## 4. Stop the local containers

```bash
    docker stop kafka kafka-ui
    docker network rm kafka-net
```

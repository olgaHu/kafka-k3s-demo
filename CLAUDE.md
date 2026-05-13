# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A Kafka learning project simulating an e-commerce order event system. A single producer generates `OrderEvent` messages to a Kafka topic; three independent consumer groups (inventory, payment, notification) each consume every message. The producer and infrastructure run in Docker Compose; the three consumers are deployed to K3s.

## Build Commands

### Building Java services (on host)
```bash
# Build a single service JAR (skip tests — there are none)
cd <service-dir> && mvn package -DskipTests

# Build all consumer JARs in parallel
cd inventory-service  && mvn package -DskipTests -q
cd payment-service    && mvn package -DskipTests -q
cd notification-service && mvn package -DskipTests -q
```

### Building Docker images
The multi-stage Dockerfiles (`FROM maven:3.9-eclipse-temurin-17-alpine AS build`) can fail on `mvn dependency:go-offline` if Docker Hub is unreachable via IPv6. The proven workaround is to build JARs on host first, then build a runtime-only image inline:

```bash
docker build -f - -t kafka-inventory-service:latest ./inventory-service <<'EOF'
FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY target/*.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
EOF
```

### Running infrastructure
```bash
export HOST_IP=$(hostname -I | awk '{print $1}')   # must be set before docker compose
HOST_IP=$HOST_IP docker compose up -d
HOST_IP=$HOST_IP docker compose up -d --build producer   # rebuild producer image
```

### Deploying consumers to K3s
K3s uses its own containerd — images must be explicitly imported from Docker:
```bash
docker save kafka-inventory-service:latest | sudo k3s ctr images import -
envsubst < k8s/kafka-inventory-deployment.yaml | kubectl apply -f -
```
`envsubst` substitutes `${HOST_IP}` in the YAML before applying. The `k8s/build-and-deploy.sh` script automates all three services.

## Architecture

### Dual-network design
Kafka advertises **two listeners**:
- `PLAINTEXT://kafka:29092` — used by the producer container inside the Docker network
- `PLAINTEXT_HOST://${HOST_IP}:9092` — advertised to K3s pods outside Docker

This is why `HOST_IP` must be set at `docker compose up` time: the address is baked into Kafka's advertised listener and broadcast to all clients on connection. If the host IP changes (e.g. after reboot), Kafka must be restarted and K3s deployments must be re-applied with the new IP.

### Topic and partition ownership
`KafkaTopicConfig` (producer only) creates the `order-created` topic with `partitions: 3` on producer startup. `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` is set on the broker so no other service accidentally creates the topic.

### JSON deserialization across service boundaries
Each service defines its own `OrderEvent` class under its own package. Consumers set:
```yaml
spring.json.use.type.headers: false
spring.json.value.default.type: com.example.<service>.model.OrderEvent
```
This ignores the `__TypeId__` header that Spring Kafka embeds (which carries the producer's class path) and forces deserialization to the local class. Without this, consumers would throw `ClassCastException`.

### Partition → scale ceiling
Each consumer group can only assign one consumer per partition. With `partitions: 3`, scaling any deployment beyond `--replicas=3` results in idle pods. To increase the ceiling, the topic's partition count must be increased first (via Kafka UI or AdminClient).

### K3s image pull policy
All three K8s deployments use `imagePullPolicy: Never`. Images must be imported into K3s containerd before the deployment is applied, or pods will stay in `ErrImagePull`.

## Key Configuration

| Parameter | Location | Value |
|---|---|---|
| Topic partition count | `producer/src/main/resources/application.yml` | `kafka.topic.partitions: 3` |
| Producer send rate | `OrderProducerService.java` | `@Scheduled(fixedRate = 200)` = 5 msg/s |
| Kafka external port | `docker-compose.yml` | `9092` |
| Kafka UI | `docker-compose.yml` | `HOST_IP:8090` |
| PostgreSQL port | `docker-compose.yml` | `5433` (5432 already in use) |

## Port Constraints
Ports `5672`, `15672` (RabbitMQ) and `5432` (PostgreSQL) are occupied by another project on this host and must not be used.

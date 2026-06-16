# Kafka + Prometheus + Grafana Monitoring Demo

![Python](https://img.shields.io/badge/Python-3.12-blue)
![Kafka](https://img.shields.io/badge/Kafka-3.9-black)
![Prometheus](https://img.shields.io/badge/Prometheus-Monitoring-orange)
![Grafana](https://img.shields.io/badge/Grafana-Dashboarding-F46800)
![License](https://img.shields.io/badge/License-MIT-green)

A complete end-to-end streaming pipeline demonstrating:

* Kafka producer and consumer applications
* Prometheus metrics collection
* Grafana dashboards
* Docker Compose deployment
* Basic observability patterns for Data Engineers and DevOps Engineers

The project simulates a data pipeline where a producer continuously publishes events to Kafka and a consumer processes them while exposing operational metrics.

**Author:** Esmail Ebrahim Hamza

---

## Architecture

```text
┌──────────┐
│ Producer │
└────┬─────┘
     │
     ▼
┌──────────┐
│  Kafka   │
└────┬─────┘
     │
     ▼
┌──────────┐
│ Consumer │
└────┬─────┘
     │
     ▼
┌─────────────┐
│ Prometheus  │
└────┬────────┘
     │
     ▼
┌──────────┐
│ Grafana  │
└──────────┘
```

---

## Features

### Producer

* Generates synthetic events
* Publishes messages to Kafka
* Exposes Prometheus metrics
* Automatic retry handling
* Health monitoring

### Consumer

* Consumes Kafka messages
* Simulates processing latency
* Tracks processing metrics
* Health monitoring
* Error tracking

### Observability

Prometheus collects:

* Messages produced
* Messages consumed
* Producer health
* Consumer health
* Processing latency
* Error counts
* Producer/consumer throughput

Grafana dashboard includes:

* Messages produced per second
* Messages consumed per second
* Total messages produced
* Total messages consumed
* Producer health status
* Consumer health status
* Processing latency (P95)
* Producer send latency (P95)
* Consumer error rate
* Producer vs Consumer rate difference
* Seconds since last produced message
* Seconds since last consumed message

---

## Project Structure

```text
.
├── producer.py
├── consumer.py
├── Dockerfile
├── docker-compose.yml
├── prometheus.yml
├── requirements.txt
├── grafana/
│   ├── dashboards-json/
│   │   └── workshop-dashboard.json
│   └── provisioning/
│       ├── dashboards/
│       └── datasources/
└── README.md
```

---

## Prerequisites

* Docker
* Docker Compose

Verify installation:

```bash
docker --version
docker compose version
```

---

## Quick Start

Clone the repository:

```bash
git clone https://github.com/EsmailEbrahim/kafka-prometheus-grafana-demo.git
cd kafka-prometheus-grafana-demo
```

Start the stack:

```bash
docker compose up --build
```

---

## Services

| Service          | URL                           |
| ---------------- | ----------------------------- |
| Grafana          | http://localhost:3000         |
| Prometheus       | http://localhost:9090         |
| Producer Metrics | http://localhost:8000/metrics |
| Consumer Metrics | http://localhost:8001/metrics |
| Kafka            | localhost:9092                |

---

## Grafana Login

```text
Username: admin
Password: admin
```

The dashboard is automatically provisioned at startup.

Navigate to:

```text
Dashboards → Workshop → DevOps for Data Engineers - Kafka Pipeline
```

---

## Available Metrics

### Producer

```text
producer_messages_produced_total
producer_errors_total
producer_health
producer_last_send_timestamp_seconds
producer_send_latency_seconds_bucket
producer_send_latency_seconds_count
producer_send_latency_seconds_sum
```

### Consumer

```text
consumer_messages_consumed_total
consumer_errors_total
consumer_health
consumer_processing_latency_seconds
consumer_last_message_timestamp_seconds
```

---

## Example PromQL Queries

Messages produced per second:

```promql
rate(producer_messages_produced_total[1m])
```

Messages consumed per second:

```promql
rate(consumer_messages_consumed_total[1m])
```

Consumer latency (P95):

```promql
histogram_quantile(
  0.95,
  sum by (le)(
    rate(consumer_processing_latency_seconds_bucket[5m])
  )
)
```

Producer-consumer gap:

```promql
sum(rate(producer_messages_produced_total[1m]))
-
sum(rate(consumer_messages_consumed_total[1m]))
```

Producer latency (P95):

```promql
histogram_quantile(
  0.95,
  sum by (le)(
    rate(producer_send_latency_seconds_bucket[5m])
  )
)
```

---

## Stop the Stack

```bash
docker compose down
```

Remove all persisted data:

```bash
docker compose down -v
```

---

## Learning Objectives

This project demonstrates:

* Kafka fundamentals
* Event-driven architectures
* Prometheus instrumentation
* Grafana dashboarding
* Docker Compose orchestration
* Service health monitoring
* Operational observability
* Data Engineering DevOps practices

---

## License

MIT License

---

## Maintainer

Created by **Esmail Ebrahim Hamza** • GitHub: @EsmailEbrahim

If you have questions, suggestions, or would like to contribute, please open an issue or submit a pull request.

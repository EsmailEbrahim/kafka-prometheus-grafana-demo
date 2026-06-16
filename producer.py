import json
import os
import time
from datetime import datetime, timezone
import logging

from kafka import KafkaProducer
from kafka.errors import KafkaError
from prometheus_client import Counter, Gauge, Histogram, start_http_server

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "data-events")
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))
INTERVAL = float(os.getenv("PRODUCE_INTERVAL_SECONDS", "1"))


messages_produced_total = Counter(
    "producer_messages_produced_total",
    "Total number of messages produced",
)
producer_errors_total = Counter(
    "producer_errors_total",
    "Total number of producer errors",
)
producer_health = Gauge(
    "producer_health",
    "Producer health status: 1 = healthy, 0 = unhealthy",
)
producer_last_send_timestamp = Gauge(
    "producer_last_send_timestamp_seconds",
    "Unix timestamp of the last successful send",
)

producer_send_latency_seconds = Histogram(
    "producer_send_latency_seconds",
    "Time spent sending messages",
    buckets=(0.01, 0.05, 0.1, 0.2, 0.5, 1, 2),
)


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda v: v.encode("utf-8") if v else None,
        retries=5,
        linger_ms=10,
        acks="all",
    )


def main() -> None:
    start_http_server(METRICS_PORT)
    producer_health.set(0)

    producer = None
    sequence = 0

    while True:
        try:
            if producer is None:
                producer = build_producer()
                producer_health.set(1)

            payload = {
                "event_id": f"evt-{int(time.time() * 1000)}",
                "sequence": sequence,
                "source": "devops-workshop",
                "created_at": datetime.now(timezone.utc).isoformat(),
            }

            start = time.perf_counter()

            producer.send(TOPIC, value=payload, key="demo")
            producer.flush(timeout=5)

            producer_send_latency_seconds.observe(
                time.perf_counter() - start
            )

            messages_produced_total.inc()
            producer_last_send_timestamp.set(time.time())
            sequence += 1

            time.sleep(INTERVAL)

        except KafkaError:
            logger.exception("Kafka error in producer")
            producer_errors_total.inc()
            producer_health.set(0)
            try:
                if producer:
                    producer.close()
            except Exception:
                pass
            producer = None
            time.sleep(2)
        except Exception:
            logger.exception("Unexpected error in producer")
            producer_errors_total.inc()
            producer_health.set(0)

            try:
                if producer:
                    producer.close()
            except Exception:
                pass

            producer = None
            time.sleep(2)


if __name__ == "__main__":
    main()

import json
import os
import time
from datetime import datetime, timezone
import logging
import signal
import sys

from kafka import KafkaConsumer
from kafka.errors import KafkaError
from prometheus_client import Counter, Gauge, Histogram, start_http_server

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "data-events")
GROUP_ID = os.getenv("GROUP_ID", "data-engineers-demo")
METRICS_PORT = int(os.getenv("METRICS_PORT", "8001"))
PROCESSING_DELAY = float(os.getenv("PROCESSING_DELAY_SECONDS", "0.2"))


messages_consumed_total = Counter(
    "consumer_messages_consumed_total",
    "Total number of messages consumed",
)
consumer_errors_total = Counter(
    "consumer_errors_total",
    "Total number of consumer errors",
)
consumer_health = Gauge(
    "consumer_health",
    "Consumer health status: 1 = healthy, 0 = unhealthy",
)
consumer_processing_latency_seconds = Histogram(
    "consumer_processing_latency_seconds",
    "Time spent processing each message",
    buckets=(0.05, 0.1, 0.2, 0.5, 1, 2, 5),
)
consumer_last_message_timestamp = Gauge(
    "consumer_last_message_timestamp_seconds",
    "Unix timestamp of the last processed message",
)


def build_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP_ID,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda v: v.decode("utf-8") if v else None,
        consumer_timeout_ms=1000,
        session_timeout_ms=10000,
    )


def process_message(message: dict) -> None:
    time.sleep(PROCESSING_DELAY)
    _ = message.get("event_id")
    _ = datetime.now(timezone.utc).isoformat()


def main() -> None:
    start_http_server(METRICS_PORT)
    consumer_health.set(0)

    consumer = None

    while True:
        try:
            if consumer is None:
                consumer = build_consumer()
                consumer_health.set(1)

            for record in consumer:
                start = time.perf_counter()
                try:
                    process_message(record.value)
                    messages_consumed_total.inc()
                    consumer_last_message_timestamp.set(time.time())
                finally:
                    consumer_processing_latency_seconds.observe(
                        time.perf_counter() - start
                    )
        except KafkaError:
            logger.exception("Kafka error in consumer")
            consumer_errors_total.inc()
            consumer_health.set(0)
            try:
                if consumer:
                    consumer.close()
            except Exception:
                pass
            consumer = None
            time.sleep(2)
        except Exception:
            logger.exception("Unexpected error in consumer")
            consumer_errors_total.inc()
            consumer_health.set(0)

            try:
                if consumer:
                    consumer.close()
            except Exception:
                pass

            consumer = None
            time.sleep(2)


def shutdown(signum, frame):
    sys.exit(0)

signal.signal(signal.SIGINT, shutdown)
signal.signal(signal.SIGTERM, shutdown)

if __name__ == "__main__":
    main()

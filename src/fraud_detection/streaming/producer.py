import json
import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List

from confluent_kafka import KafkaError, Producer

from fraud_detection.data.load_data import load_splitted_data

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("transactions_producer")


def delivery_callback(err: KafkaError, msg: Any) -> None:
    """Callback triggered once message delivery completes or fails."""
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.info(
            f"Delivered event to topic='{msg.topic()}' partition=[{msg.partition()}] offset={msg.offset()}"
        )


def create_producer(bootstrap_servers: str = "localhost:9092", client_id: str = "transactions-producer") -> Producer:
    """Initialize and return a Confluent Kafka Producer instance."""
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": client_id,
        "acks": "all",  # Ensure leader and replicas acknowledge
        "retries": 3,
        "linger.ms": 5,  # Slight batching efficiency
    }
    return Producer(conf)


def generate_sample_transaction() -> List[Dict[str, Any]]:
    """Generate a sample transaction event following the PaySim schema contract."""

    df = load_splitted_data("data/raw/pay_sim_data.csv", "test")

    event_df = df.head(10).copy()

    event_df["event_id"] = [uuid.uuid4().hex[:10] for _ in range(len(event_df))]
    event_df["event_time"] = [datetime.now(timezone.utc).isoformat() for _ in range(len(event_df))]

    return event_df.to_dict(orient="records") # convert to List of Dict


def publish_transaction(producer: Producer, topic: str, event: Dict[str, Any]) -> None:
    """Serialize and send transaction event to Kafka."""
    key = event["event_id"]
    payload = json.dumps(event).encode("utf-8")

    # produce() is asynchronous
    producer.produce(
        topic=topic,
        key=key.encode("utf-8"),
        value=payload,
        callback=delivery_callback,
    )
    # Serve delivery report callbacks from previous produce requests
    producer.poll(0)


def main():
    bootstrap_servers = "localhost:9092"
    topic = "transactions"

    logger.info(f"Starting sample producer (Broker: {bootstrap_servers}, Topic: {topic})")
    producer = create_producer(bootstrap_servers=bootstrap_servers)

    try:
        # Publish 5 sample transactions
        event = generate_sample_transaction()
        for i in range(len(event)):
            logger.info(f"Producing transaction of event_id: {event[i]["event_id"]}")
            publish_transaction(producer, topic, event[i])
            time.sleep(0.5) # work as event rate [delay = 1/event per sec] (now delay=0.5)

    except KeyboardInterrupt:
        logger.info("Producer interrupted by user.")
    finally:
        # Wait for all outstanding messages to be delivered
        logger.info("Flushing producer buffer...")
        remaining = producer.flush(timeout=10)
        if remaining > 0:
            logger.warning(f"{remaining} messages still in buffer after timeout.")
        else:
            logger.info("All messages successfully flushed.")


if __name__ == "__main__":
    main()

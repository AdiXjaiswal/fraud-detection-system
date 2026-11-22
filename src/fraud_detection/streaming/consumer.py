import json
import logging
from typing import Any, Dict

from confluent_kafka import Consumer, KafkaError, KafkaException

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("transactions_consumer")


def create_consumer(
    bootstrap_servers: str = "localhost:9092",
    group_id: str = "fraud-detection-group",
    auto_offset_reset: str = "earliest",
) -> Consumer:
    """Initialize and return a Confluent Kafka Consumer instance."""
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset": auto_offset_reset,
        "enable.auto.commit": True,
        "auto.commit.interval.ms": 5000,
    }
    return Consumer(conf)


def process_transaction(transaction: Dict[str, Any]) -> None:
    """Sample handler for received transaction event.
    
    In full implementation, this calls feature extraction and the inference model.
    """
    event_id = transaction.get("event_id")
    tx_type = transaction.get("type")
    amount = transaction.get("amount", 0.0)
    origin = transaction.get("nameOrig")
    dest = transaction.get("nameDest")

    logger.info(
        f"[PROCESSING] Event: {event_id} | Type: {tx_type} | Amount: ${amount:,.2f} | "
        f"From: {origin} -> To: {dest}"
    )


def main():
    bootstrap_servers = "localhost:9092"
    topic = "transactions"
    group_id = "fraud-detection-group"

    logger.info(f"Initializing consumer for topic '{topic}' with group '{group_id}'...")
    consumer = create_consumer(bootstrap_servers=bootstrap_servers, group_id=group_id)
    consumer.subscribe([topic])

    try:
        logger.info("Consumer is listening for events (Press Ctrl+C to stop)...")
        while True:
            # Poll broker for new messages (timeout in seconds)
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.debug(
                        f"Reached end of partition for {msg.topic()} [{msg.partition()}] at offset {msg.offset()}"
                    )
                else:
                    raise KafkaException(msg.error())
            else:
                try:
                    # Decode JSON payload
                    raw_val = msg.value().decode("utf-8")
                    tx_data = json.loads(raw_val)
                    logger.info(
                        f"Received message from topic '{msg.topic()}', "
                        f"partition [{msg.partition()}] at offset {msg.offset()}"
                    )
                    process_transaction(tx_data)
                except (json.JSONDecodeError, UnicodeDecodeError) as e:
                    logger.error(f"Failed to parse message payload at offset {msg.offset()}: {e}")

    except KeyboardInterrupt:
        logger.info("Stopping consumer gracefully...")
    finally:
        # Close down consumer to commit final offsets and leave group
        consumer.close()
        logger.info("Consumer closed.")


if __name__ == "__main__":
    main()

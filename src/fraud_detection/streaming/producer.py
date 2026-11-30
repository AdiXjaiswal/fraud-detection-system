import json
import logging
from typing import Any, Dict, Optional

from confluent_kafka import KafkaError, Producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("transactions_producer")

_default_producer: Optional[Producer] = None


def delivery_callback(err: KafkaError, msg: Any) -> None:
    """Callback triggered once message delivery completes or fails."""
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.info(
            f"Delivered transaction to topic='{msg.topic()}' "
            f"partition=[{msg.partition()}] offset={msg.offset()}"
        )


def create_producer(
    bootstrap_servers: str = "localhost:9092",
    client_id: str = "transactions-producer",
) -> Producer:
    """Initialize and return a configured Confluent Kafka Producer."""
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "client.id": client_id,
        "acks": "all",  # All in-sync replicas must acknowledge
        "retries": 3,
        "linger.ms": 5,  # Micro-batching efficiency
    }
    return Producer(conf)


def get_default_producer(bootstrap_servers: str = "localhost:9092") -> Producer:
    """Lazily initialize and return a shared singleton Producer instance."""
    global _default_producer
    if _default_producer is None:
        _default_producer = create_producer(bootstrap_servers=bootstrap_servers)
    return _default_producer


def publish_transaction(
    transaction: Any,
    topic: str = "transactions",
    producer: Optional[Producer] = None,
) -> None:
    """Serialize and publish a preprocessed transaction to Kafka.

    Parameters
    ----------
    transaction : Dict[str, Any] or Producer (if called with legacy (producer, topic, tx))
        Transaction dictionary containing 'transaction_id' and feature fields.
    topic : str, default 'transactions'
        Kafka topic to publish to.
    producer : Optional[Producer], default None
        Specific Producer to use. If None, uses shared default producer.
    """
    # Support both (transaction, topic=..., producer=...) and (producer, topic, transaction)
    if hasattr(transaction, "produce"):
        target_producer = transaction
        target_topic = topic
        target_tx = producer
    else:
        target_producer = producer or get_default_producer()
        target_topic = topic
        target_tx = transaction

    if target_tx is None:
        raise ValueError("Transaction payload cannot be None.")

    # Convert pandas Series or mapping to dict if needed
    if hasattr(target_tx, "to_dict"):
        payload_dict = target_tx.to_dict()
    else:
        payload_dict = dict(target_tx)

    # Use transaction_id as the Kafka partitioning key
    txn_id = str(payload_dict.get("transaction_id", ""))
    key = txn_id.encode("utf-8") if txn_id else None

    # Safe JSON serialization handling numpy/datetime scalars
    payload = json.dumps(payload_dict, default=str).encode("utf-8")

    # Publish asynchronously
    target_producer.produce(
        topic=target_topic,
        key=key,
        value=payload,
        callback=delivery_callback,
    )
    # Trigger delivery report callbacks
    target_producer.poll(0)


def flush_producer(producer: Optional[Producer] = None, timeout: float = 10.0) -> int:
    """Flush pending messages in the producer buffer.

    Returns the number of remaining messages still in buffer after timeout.
    """
    p = producer or _default_producer
    if p is not None:
        return p.flush(timeout=timeout)
    return 0

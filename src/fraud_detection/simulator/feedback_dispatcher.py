import logging
import random
import time
import uuid

from fraud_detection.streaming.feedback_producer import publish_feedbacks, flush_producer
from fraud_detection.database.repositories.feed_buffer_repository import retrieve_feedback_buffer, update_feedback_buffer_status

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("feedback_desipatcher")


def dispatch_feedbacks(txn_ids):
    """
    Dispatch feedback for verified transactions to the feedback Kafka topic.

    This function simulates delayed feedback by retrieving PENDING records
    from the feedback buffer and streaming them to Kafka. The delay is inherent
    in when txn_generator.py stores labels vs when consumer.py processes transactions.
    """

    feedback_df = retrieve_feedback_buffer(txn_ids, status="PENDING")

    total_records = len(feedback_df)
    logger.info(f"Preparing {total_records:,} feedbacks for streaming...")

    if total_records == 0:
        logger.warning("No pending feedbacks found in buffer")
        return

    # Assign unique feedbacks identifiers compatible with PostgreSQL
    start_id = int(time.time() * 1000)
    feedback_df["feedback_id"] = [f"F{start_id + i}" for i in range(total_records)]

    logger.info(f"Beginning Kafka streaming to 'feedbacks' topic...")
    published_count = 0

    delay_range = (0.0001, 0.0003)

    try:
        for tx in feedback_df.to_dict(orient="records"):
            publish_feedbacks(tx)
            published_count += 1

            if published_count % 1000 == 0 or published_count == total_records:
                logger.info(f"Streamed {published_count:,}/{total_records:,} feedbacks.")

            time.sleep(random.uniform(*delay_range))

    except KeyboardInterrupt:
        logger.info(f"Streaming halted by user after {published_count:,} feedbacks.")
    finally:
        logger.info("Flushing Kafka producer buffer...")
        remaining = flush_producer(timeout=10.0) or 0
        if remaining > 0:
            logger.warning(f"{remaining} messages remaining in buffer.")
        else:
            logger.info("All feedback successfully published and flushed.")

        # Update status only for the ones that were actually sent
        if published_count > 0 and len(feedback_df) > 0:
            updated_txns = feedback_df["transaction_id"].tolist()
            update_feedback_buffer_status(updated_txns, status="CONSUMED")

    logger.info("Feedback dispatch completed.")

    
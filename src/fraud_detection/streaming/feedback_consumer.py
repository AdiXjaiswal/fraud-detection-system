import json
import logging
import time
import uuid
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd
from confluent_kafka import Consumer, KafkaError, KafkaException
from sqlalchemy import text

from fraud_detection.database.repositories.feedback_repository import insert_feedbacks
from fraud_detection.database.repositories.feed_buffer_repository import update_feedback_buffer_status, delete_feedback_buffer
from fraud_detection.database.repositories.fraud_alert_repository import update_fraud_alerts
from fraud_detection.database.session import SessionLocal

# Micro-batching default configuration
BATCH_SIZE = 500
BATCH_TIMEOUT_SEC = 1.0

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("feedbacks_consumer")


class FeedbackConsumer:
    """Kafka streaming consumer for delayed ground-truth feedback with micro-batching and state tracking."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        topic: str = "feedbacks",
        group_id: str = "fraud-feedback-group",
        auto_offset_reset: str = "earliest",
        batch_size: int = BATCH_SIZE,
        batch_timeout_sec: float = BATCH_TIMEOUT_SEC,
        processing_delay_sec: float = 0.006,  # Delay between feedback messages (simulates processing time)
    ):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id
        self.auto_offset_reset = auto_offset_reset
        self.batch_size = batch_size
        self.batch_timeout_sec = batch_timeout_sec
        self.processing_delay_sec = processing_delay_sec

        # Running operational state & counters
        self.total_feedbacks_processed: int = 0
        self.total_actual_fraud_count: int = 0
        self.total_batch_count: int = 0
        self.processed_txn_ids: List[str] = []

        # Micro-batch buffer
        self.batch_buffer: List[Dict[str, Any]] = []
        self.last_flush_time: float = time.time()
        self.consumer: Optional[Consumer] = None

    def create_kafka_consumer(self) -> Consumer:
        """Initialize and return a configured Confluent Kafka Consumer instance."""
        conf = {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.group_id,
            "auto.offset.reset": self.auto_offset_reset,
            "enable.auto.commit": True,
            "auto.commit.interval.ms": 5000,
        }
        return Consumer(conf)

    def process_batch(self, feedbacks: List[Dict[str, Any]]) -> Optional[pd.DataFrame]:
        """Process a micro-batch of feedbacks: store in DB -> update fraud_alerts -> log summary."""
        if not feedbacks:
            return None

        batch_df = pd.DataFrame(feedbacks)

        if "feedback_id" not in batch_df.columns:
            batch_df["feedback_id"] = [f"F{uuid.uuid4().hex[:12]}" for _ in range(len(batch_df))]

        if "transaction_id" not in batch_df.columns:
            logger.error("Feedback batch missing 'transaction_id' column; skipping batch.")
            return None

        # Normalize ground-truth label from 'actual_label' or 'isFraud'
        if "actual_label" not in batch_df.columns:
            if "isFraud" in batch_df.columns:
                batch_df["actual_label"] = batch_df["isFraud"]
            else:
                logger.error("Feedback batch missing 'actual_label'/'isFraud' column; skipping batch.")
                return None

        batch_df["actual_label"] = batch_df["actual_label"].astype(bool)

        # Filter to transaction_ids already persisted in 'transactions' (prevents FK violation)
        txn_id_list = list(dict.fromkeys(batch_df["transaction_id"].astype(str).tolist()))
        existing_txn_ids = set()
        try:
            with SessionLocal() as session:
                rows = session.execute(
                    text("SELECT transaction_id FROM transactions WHERE transaction_id = ANY(:txn_ids)"),
                    {"txn_ids": txn_id_list},
                ).fetchall()
                existing_txn_ids = {r[0] for r in rows}
        except Exception as e:
            logger.error(f"Failed to verify existing transactions in DB: {e}")
            return None

        missing_mask = ~batch_df["transaction_id"].astype(str).isin(existing_txn_ids)
        if missing_mask.any():
            missing_count = int(missing_mask.sum())
            logger.warning(
                f"{missing_count} feedback(s) skipped because their transaction_id is not yet in 'transactions'."
            )
            batch_df = batch_df.loc[~missing_mask].copy()
            if batch_df.empty:
                return None

        feedback_db_df = batch_df[["feedback_id", "transaction_id", "actual_label"]].copy()

        # Ensure actual_label is boolean before DB operations
        if "actual_label" not in feedback_db_df.columns:
            feedback_db_df["actual_label"] = batch_df.get("actual_label", False)

        # Store feedbacks in transaction_feedback table
        feedbacks_saved = False
        try:
            insert_feedbacks(feedback_db_df)
            feedbacks_saved = True
            # Update status in feedback_buffer table
            txn_id_list = batch_df["transaction_id"].tolist()
            update_feedback_buffer_status(txn_id_list, status="CONSUMED")
        except Exception as e:
            logger.error(f"Database insertion failed in table 'transaction_feedback' for batch of {len(batch_df)}: {e}")

        # Update status in fraud_alerts table for matching transactions
        alert_update_df = batch_df[["transaction_id", "actual_label"]].copy()
        alert_update_df["status"] = np.where(
            alert_update_df["actual_label"], "CONFIRMED_FRAUD", "FALSE_POSITIVE"
        )
        try:
            update_fraud_alerts(alert_update_df[["transaction_id", "status"]])
        except Exception as e:
            logger.error(f"Database update failed in table 'fraud_alerts' for batch of {len(batch_df)}: {e}")

        if not feedbacks_saved:
            return None

        fraud_in_batch = int(batch_df["actual_label"].sum())
        self.total_batch_count += 1
        self.total_actual_fraud_count += fraud_in_batch
        self.total_feedbacks_processed += len(batch_df)
        self.processed_txn_ids.extend(batch_df["transaction_id"].astype(str).tolist())

        logger.info(
            f"[FEEDBACK BATCH #{self.total_batch_count}] Processed {len(batch_df)} feedbacks | "
            f"Actual Frauds: {fraud_in_batch} | Cumulative Total: {self.total_feedbacks_processed}"
        )

        for idx in range(len(batch_df)):
            fb_id = batch_df.iloc[idx]["feedback_id"]
            txn_id = batch_df.iloc[idx]["transaction_id"]
            is_fraud = bool(batch_df.iloc[idx]["actual_label"])
            label_str = "FRAUD" if is_fraud else "LEGITIMATE"
            logger.info(f"[FEEDBACK] ID: {fb_id} | Txn: {txn_id} | Actual Label: {label_str}")

            # Apply configurable delay between feedback messages
            if self.processing_delay_sec > 0 and idx < len(batch_df) - 1:
                time.sleep(self.processing_delay_sec)

        return batch_df

    def process_feedback(self, feedback: Dict[str, Any]) -> Optional[pd.DataFrame]:
        """Single-feedback handler for testing and convenience."""
        if not feedback:
            return None
        return self.process_batch([feedback])

    def flush(self) -> Optional[pd.DataFrame]:
        """Flush and process any pending messages in batch buffer."""
        if not self.batch_buffer:
            return None
        result = self.process_batch(self.batch_buffer)
        self.batch_buffer.clear()
        self.last_flush_time = time.time()
        return result

    def get_prediction_accuracy_stats(self) -> Dict[str, int]:
        """Compare stored predictions against actual feedback labels for this session's transactions."""
        stats = {
            "evaluated": 0,
            "correct": 0,
            "wrong": 0,
            "tp": 0,
            "tn": 0,
            "fp": 0,
            "fn": 0,
        }
        if not self.processed_txn_ids:
            return stats

        unique_txn_ids = list(dict.fromkeys(self.processed_txn_ids))
        query = text("""
            SELECT
                COUNT(*) FILTER (WHERE p.predicted_label = tf.actual_label) AS correct_count,
                COUNT(*) FILTER (WHERE p.predicted_label != tf.actual_label) AS wrong_count,
                COUNT(*) FILTER (WHERE p.predicted_label = TRUE AND tf.actual_label = TRUE) AS tp,
                COUNT(*) FILTER (WHERE p.predicted_label = FALSE AND tf.actual_label = FALSE) AS tn,
                COUNT(*) FILTER (WHERE p.predicted_label = TRUE AND tf.actual_label = FALSE) AS fp,
                COUNT(*) FILTER (WHERE p.predicted_label = FALSE AND tf.actual_label = TRUE) AS fn
            FROM transaction_feedback tf
            JOIN predictions p ON p.transaction_id = tf.transaction_id
            WHERE tf.transaction_id = ANY(:txn_ids)
        """)

        try:
            with SessionLocal() as session:
                row = session.execute(query, {"txn_ids": unique_txn_ids}).mappings().one()
                stats["correct"] = int(row["correct_count"] or 0)
                stats["wrong"] = int(row["wrong_count"] or 0)
                stats["tp"] = int(row["tp"] or 0)
                stats["tn"] = int(row["tn"] or 0)
                stats["fp"] = int(row["fp"] or 0)
                stats["fn"] = int(row["fn"] or 0)
                stats["evaluated"] = stats["correct"] + stats["wrong"]
        except Exception as e:
            logger.error(f"Failed to compute prediction accuracy stats: {e}")

        return stats

    def print_summary(self) -> None:
        """Display operational summary of processed feedbacks and model prediction accuracy."""
        legit_count = self.total_feedbacks_processed - self.total_actual_fraud_count
        fraud_pct = (
            (self.total_actual_fraud_count / self.total_feedbacks_processed * 100.0)
            if self.total_feedbacks_processed > 0
            else 0.0
        )
        eval_stats = self.get_prediction_accuracy_stats()
        accuracy_pct = (
            (eval_stats["correct"] / eval_stats["evaluated"] * 100.0)
            if eval_stats["evaluated"] > 0
            else 0.0
        )

        print("\n" + "=" * 42)
        print("            FEEDBACK SUMMARY              ")
        print("=" * 42)
        print(f"Total Batches Processed:      {self.total_batch_count:,}")
        print(f"Total Feedbacks Processed:    {self.total_feedbacks_processed:,}")
        print(f"Total Actual Legitimate:      {legit_count:,}")
        print(f"Total Actual Fraud:           {self.total_actual_fraud_count:,}")
        print(f"Actual Fraud Rate:            {fraud_pct:.2f}%")
        print("-" * 42)
        print("         MODEL EVALUATION SUMMARY         ")
        print("-" * 42)
        print(f"Evaluated (Matched in DB):    {eval_stats['evaluated']:,}")
        print(f"Correct Predictions:          {eval_stats['correct']:,} ({accuracy_pct:.2f}%)")
        print(f"Wrong Predictions:            {eval_stats['wrong']:,}")
        print(f"  TP (Fraud -> Fraud):        {eval_stats['tp']:,}")
        print(f"  TN (Legit -> Legit):        {eval_stats['tn']:,}")
        print(f"  FP (Legit -> Fraud):        {eval_stats['fp']:,}")
        print(f"  FN (Fraud -> Legit):        {eval_stats['fn']:,}")
        print("=" * 42 + "\n")

    def get_metrics(self) -> Dict[str, Any]:
        """Return metrics dictionary for monitoring dashboards or APIs."""
        legit_count = self.total_feedbacks_processed - self.total_actual_fraud_count
        fraud_pct = (
            (self.total_actual_fraud_count / self.total_feedbacks_processed * 100.0)
            if self.total_feedbacks_processed > 0
            else 0.0
        )
        return {
            "total_batches_processed": self.total_batch_count,
            "total_feedbacks_processed": self.total_feedbacks_processed,
            "total_actual_legitimate_count": legit_count,
            "total_actual_fraud_count": self.total_actual_fraud_count,
            "actual_fraud_rate_pct": fraud_pct,
            "pending_in_buffer": len(self.batch_buffer),
        }

    def start(self) -> None:
        """Start consumer loop to poll Kafka feedbacks topic, buffer micro-batches, and persist."""
        logger.info(
            f"Initializing feedback consumer for topic '{self.topic}' with group '{self.group_id}'..."
        )
        self.consumer = self.create_kafka_consumer()
        self.consumer.subscribe([self.topic])

        self.batch_buffer.clear()
        self.last_flush_time = time.time()

        logger.info(
            f"Feedback consumer listening (Batch Size: {self.batch_size}, Timeout: {self.batch_timeout_sec}s)... "
            f"Press Ctrl+C to stop."
        )

        try:
            while True:
                msg = self.consumer.poll(timeout=0.5)

                if msg is not None:
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            logger.debug(
                                f"Reached end of partition for {msg.topic()} [{msg.partition()}] at offset {msg.offset()}"
                            )
                        else:
                            raise KafkaException(msg.error())
                    else:
                        try:
                            raw_val = msg.value().decode("utf-8")
                            fb_data = json.loads(raw_val)
                            self.batch_buffer.append(fb_data)
                        except (json.JSONDecodeError, UnicodeDecodeError) as e:
                            logger.error(f"Failed to parse message payload at offset {msg.offset()}: {e}")

                time_since_flush = time.time() - self.last_flush_time
                if len(self.batch_buffer) >= self.batch_size or (
                    len(self.batch_buffer) > 0 and time_since_flush >= self.batch_timeout_sec
                ):
                    self.flush()

        except KeyboardInterrupt:
            logger.info("Stopping feedback consumer gracefully...")
        finally:
            try:
                # Check for any PENDING feedbacks in buffer that weren't dispatched
                # These might be from txn_generator that consumer.py didn't pick up

                query = text("SELECT * FROM feedback_buffer WHERE status = 'PENDING'")
                with SessionLocal.begin() as session:
                    result = session.execute(query)
                    pending_feedbacks = [dict(row._mapping) for row in result.fetchall()]

                if pending_feedbacks:
                    logger.warning(f"Found {len(pending_feedbacks)} PENDING feedbacks in buffer - processing them")
                    self.process_batch(pending_feedbacks)

                # Clean up CONSUMED records from buffer table
                cleared = delete_feedback_buffer(status="CONSUMED")
                logger.info(f"Cleaned up {cleared} CONSUMED records from feedback_buffer table")

            except Exception as e:
                logger.error(f"Error during shutdown cleanup: {e}")

            finally:
                self.print_summary()
                if self.consumer:
                    self.consumer.close()
                logger.info("Feedback consumer closed.")


def main():
    consumer_app = FeedbackConsumer()
    consumer_app.start()


if __name__ == "__main__":
    main()

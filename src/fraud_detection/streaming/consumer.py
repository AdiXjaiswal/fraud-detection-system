import json
import logging
import time
import uuid
import threading
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd
from confluent_kafka import Consumer, KafkaError, KafkaException

from fraud_detection.data.preprocess import preprocess_pipeline
from fraud_detection.models.predict import get_prediction

from fraud_detection.simulator.feedback_dispatcher import dispatch_feedbacks

from fraud_detection.database.repositories.txn_repository import insert_transaction
from fraud_detection.database.repositories.prediction_repository import insert_predictions
from fraud_detection.database.repositories.fraud_alert_repository import insert_fraud_alerts

# Micro-batching default configuration
BATCH_SIZE = 500          # Trigger processing when 500 events accumulate
BATCH_TIMEOUT_SEC = 1.0   # Or trigger if 1 seconds elapse with pending events
# MODEL_THRESHOLD = 0.999992 #baseline_logistic_reggression
MODEL_THRESHOLD = 0.5 #random_forest_classifier_v1

# 18 exact features expected by baseline_logistic_regression model
FEATURE_COLS = [
    "step", "amount", "oldbalanceOrg", "oldbalanceDest",
    "hour_of_day", "day_of_month", "log_amount", "balanceDrainedRatio",
    "is_merchant_destination", "dest_txn_count", "dest_unique_senders",
    "dest_avg_amount", "dest_total_amount",
    "type_CASH_IN", "type_CASH_OUT", "type_DEBIT", "type_PAYMENT", "type_TRANSFER"
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("transactions_consumer")


class FraudStreamConsumer:
    """Kafka streaming consumer for real-time fraud detection with micro-batching and state tracking."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        topic: str = "transactions",
        group_id: str = "fraud-detection-group",
        auto_offset_reset: str = "earliest",
        batch_size: int = BATCH_SIZE,
        batch_timeout_sec: float = BATCH_TIMEOUT_SEC,
        model_threshold: float = MODEL_THRESHOLD,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id
        self.auto_offset_reset = auto_offset_reset
        self.batch_size = batch_size
        self.batch_timeout_sec = batch_timeout_sec
        self.model_threshold = model_threshold

        # Running operational state & counters
        self.total_transactions_processed: int = 0
        self.total_fraud_count: int = 0
        self.total_batch_count: int = 0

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

    def process_batch(self, transactions: List[Dict[str, Any]]) -> Optional[pd.DataFrame]:
        """Process a micro-batch of transactions: preprocess -> score -> update counters -> log."""
        if not transactions:
            return None

        # Convert batch of raw transactions into DataFrame
        batch_df = pd.DataFrame(transactions)
        if "transaction_id" not in batch_df.columns:
            batch_df["transaction_id"] = [f"T{uuid.uuid4().hex[:12]}" for _ in range(len(batch_df))]
        txn_ids = batch_df["transaction_id"]

        # Ensure minimal raw fields exist to safeguard against sparse events
        for num_col in ["step", "amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest"]:
            if num_col not in batch_df.columns:
                batch_df[num_col] = 0.0
        for str_col in ["type", "nameDest", "nameOrig"]:
            if str_col not in batch_df.columns:
                batch_df[str_col] = ""

        # Run feature engineering pipeline (without saving to disk)
        try:
            processed_df = preprocess_pipeline(batch_df.copy(), output_path=None)
        except Exception as e:
            logger.error(f"Feature preprocessing failed for batch of {len(batch_df)}: {e}")
            return None

        # Ensure all expected feature columns exist (e.g. one-hot dummy columns)
        for col in FEATURE_COLS:
            if col not in processed_df.columns:
                processed_df[col] = 0

        # Renaming columns according to DB schema
        db_df = batch_df.rename(columns={
            "type": "transaction_type",
            "nameOrig": "name_org",
            "oldbalanceOrg": "old_balance_org",
            "newbalanceOrig": "new_balance_org",
            "nameDest": "name_dest",
            "oldbalanceDest": "old_balance_dest",
            "newbalanceDest": "new_balance_dest",
        })

        # Storing txns into DB
        txns_saved = False
        try:
            insert_transaction(db_df)
            txns_saved = True
        except Exception as e:
            logger.error(f"Database insertion failed in table 'transactions' for batch of {len(batch_df)}: {e}")

        X_features = processed_df[FEATURE_COLS]

        # Batch model inference
        try:
            prediction_df = get_prediction(X_features, model_name="random_forest_classifier", return_proba=True)
            prediction_df['transaction_id'] = batch_df['transaction_id'].values
            prediction_df['predicted_label'] = (prediction_df['fraud_probability'] >= self.model_threshold).astype(bool)
            prediction_df['decision'] = np.where(prediction_df['predicted_label'], "FRAUD", "LEGITIMATE")
            
            # Storing predictions and fraud alerts into DB only if transactions persisted (FK constraint)
            if txns_saved:
                predictions_saved = False
                try:
                    insert_predictions(prediction_df)
                    predictions_saved = True
                except Exception as e:
                    logger.error(f"Database insertion failed in table 'predictions' for batch of {len(prediction_df)}: {e}")

                alert_df = prediction_df.loc[
                        prediction_df['predicted_label'],
                        ['transaction_id', 'prediction_id']
                    ].copy()
                if predictions_saved and len(alert_df):
                    alert_df["alert_id"] = [f"A{uuid.uuid4().hex[:12]}" for _ in range(len(alert_df))]
                    alert_df["status"] = "IN_REVIEW"

                    # Storing fraud alerts into DB
                    try:
                        insert_fraud_alerts(alert_df)
                    except Exception as e:
                        logger.error(f"Database insertion failed in table 'fraud_alerts' for batch of {len(alert_df)}: {e}")

            fraud_in_batch = int(prediction_df['predicted_label'].sum())
            self.total_batch_count += 1
            self.total_fraud_count += fraud_in_batch
            self.total_transactions_processed += len(batch_df)

        except Exception as e:
            logger.error(f"Inference failed for batch of {len(batch_df)}: {e}")
            return None

        logger.info(
            f"[BATCH PROCESSED #{self.total_batch_count}] Scored {len(batch_df)} transactions | "
            f"Flagged Frauds: {fraud_in_batch} | Cumulative Total: {self.total_transactions_processed}"
        )

        # making request for feedbacks in a separate thread
        feedback_thread = threading.Thread(
            target=dispatch_feedbacks,
            args=(batch_df["transaction_id"].tolist(),),  # Convert to list and make it a tuple
            name="feedback_request"
        )
        feedback_thread.start()

        # Log each individual transaction decision
        for idx in range(len(batch_df)):
            txn_id = txn_ids.iloc[idx]
            score = float(prediction_df.iloc[idx]['fraud_probability'])
            amount = batch_df.iloc[idx].get("amount", 0.0)
            tx_type = batch_df.iloc[idx].get("type", "UNKNOWN")

            if prediction_df.iloc[idx]['predicted_label']:
                logger.error(
                    f"🚨 [FRAUD DETECTED] Txn: {txn_id} | Type: {tx_type} | "
                    f"Amount: ${amount:,.2f} | Score: {score:.6f}"
                )
            else:
                logger.info(
                    f"✅ [LEGITIMATE] Txn: {txn_id} | Type: {tx_type} | "
                    f"Amount: ${amount:,.2f} | Score: {score:.6f}"
                )

        return batch_df

    def process_transaction(self, transaction: Dict[str, Any]) -> Optional[pd.DataFrame]:
        """Single-transaction handler for testing and backwards-compatibility."""
        if not transaction:
            return None
        return self.process_batch([transaction])

    def flush(self) -> Optional[pd.DataFrame]:
        """Flush and process any pending messages in batch buffer."""
        if not self.batch_buffer:
            return None
        result = self.process_batch(self.batch_buffer)
        self.batch_buffer.clear()
        self.last_flush_time = time.time()
        return result

    def print_summary(self) -> None:
        """Display operational summary of processed transactions."""
        legit_count = self.total_transactions_processed - self.total_fraud_count
        fraud_pct = (
            (self.total_fraud_count / self.total_transactions_processed * 100.0)
            if self.total_transactions_processed > 0
            else 0.0
        )
        print("\n" + "=" * 35)
        print("         STREAMING SUMMARY         ")
        print("=" * 35)
        print(f"Total Batches Processed:      {self.total_batch_count:,}")
        print(f"Total Transactions Processed:  {self.total_transactions_processed:,}")
        print(f"Total Legitimate Detected:    {legit_count:,}")
        print(f"Total Fraud Detected:         {self.total_fraud_count:,}")
        print(f"Fraud Rate:                   {fraud_pct:.2f}%")
        print("=" * 35 + "\n")

    def get_metrics(self) -> Dict[str, Any]:
        """Return metrics dictionary for monitoring dashboards or APIs."""
        legit_count = self.total_transactions_processed - self.total_fraud_count
        fraud_pct = (
            (self.total_fraud_count / self.total_transactions_processed * 100.0)
            if self.total_transactions_processed > 0
            else 0.0
        )
        return {
            "total_batches_processed": self.total_batch_count,
            "total_transactions_processed": self.total_transactions_processed,
            "total_legitimate_count": legit_count,
            "total_fraud_count": self.total_fraud_count,
            "fraud_rate_pct": fraud_pct,
            "pending_in_buffer": len(self.batch_buffer),
        }

    def start(self) -> None:
        """Start consumer loop to poll Kafka, buffer micro-batches, and score."""
        logger.info(
            f"Initializing consumer for topic '{self.topic}' with group '{self.group_id}'..."
        )
        self.consumer = self.create_kafka_consumer()
        self.consumer.subscribe([self.topic])

        self.batch_buffer.clear()
        self.last_flush_time = time.time()

        logger.info(
            f"Consumer listening (Batch Size: {self.batch_size}, Timeout: {self.batch_timeout_sec}s)... "
            f"Press Ctrl+C to stop."
        )

        try:
            while True:
                # Poll broker for new messages (timeout in seconds)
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
                            tx_data = json.loads(raw_val)
                            self.batch_buffer.append(tx_data)
                        except (json.JSONDecodeError, UnicodeDecodeError) as e:
                            logger.error(f"Failed to parse message payload at offset {msg.offset()}: {e}")

                # Check if batch flush condition is met: size threshold OR time threshold
                time_since_flush = time.time() - self.last_flush_time
                if len(self.batch_buffer) >= self.batch_size or (
                    len(self.batch_buffer) > 0 and time_since_flush >= self.batch_timeout_sec
                ):
                    self.flush()

        except KeyboardInterrupt:
            logger.info("Stopping consumer gracefully...")
            self.print_summary()
        finally:
            # Flush any remaining transactions in buffer before closing
            self.flush()
            if self.consumer:
                self.consumer.close()
            logger.info("Consumer closed.")

def main():
    consumer_app = FraudStreamConsumer()
    consumer_app.start()


if __name__ == "__main__":
    main()

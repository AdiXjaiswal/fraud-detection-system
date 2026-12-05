"""Transaction Simulator for the Real-Time Fraud Detection System.

Loads the test partition of the PaySim dataset, assigns unique transaction IDs,
shuffles the data, dispatches ground-truth fraud labels to the delayed feedback
simulator, removes target leakage, and streams preprocessed transactions to Kafka.
"""

import logging
import random
import threading
import time
import uuid
from typing import Optional

from fraud_detection.data.load_data import load_splitted_data
from fraud_detection.simulator.feedback_generator import store_in_buffer
from fraud_detection.streaming.producer import flush_producer, publish_transaction

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("txn_generator")


def sample_txn_gen(
    data_path: str = "data/raw/pay_sim_data.csv",
    split: str = "test",
    limit: Optional[int] = None,
    delay_range: tuple = (0.0001, 0.0003),
) -> None:
    """Generate and stream preprocessed transactions to Kafka.

    Parameters
    ----------
    data_path : str
        Path to raw PaySim CSV data.
    split : str
        Data split to use ('test' or 'train').
    limit : Optional[int]
        Limit number of rows for testing/demo purposes. If None, streams entire split.
    delay_range : tuple
        (min_delay, max_delay) in seconds between published events.
    """
    logger.info(f"Loading '{split}' split from '{data_path}'...")
    df = load_splitted_data(data_path, split)

    if limit is not None:
        df = df.head(limit).copy()

    total_records = len(df)
    logger.info(f"Preparing {total_records:,} transactions for streaming...")

    # Assign unique transaction identifiers compatible with PostgreSQL
    start_id = int(time.time() * 1000)
    df["transaction_id"] = [f"T{start_id + i}" for i in range(total_records)]

    # Shuffle transactions to simulate randomized streaming arrival
    df = df.sample(frac=1).reset_index(drop=True)

    # Separate ground-truth labels for delayed feedback (prevents model target leakage)
    feedback_thread: Optional[threading.Thread] = None
    if "isFraud" in df.columns:
        fraud_label_df = df[["transaction_id", "isFraud"]].copy()
        logger.info(f"Dispatching {len(fraud_label_df):,} labels to feedback simulator (async)...")
        feedback_thread = threading.Thread(
            target=store_in_buffer,
            args=(fraud_label_df,),
            name="feedback-store-inbuffer",
        )
        feedback_thread.start()

    # Strip leakage columns before streaming to Kafka
    drop_cols = [c for c in ["isFraud", "isFlaggedFraud"] if c in df.columns]
    if drop_cols:
        df = df.drop(columns=drop_cols)

    logger.info(f"Beginning Kafka streaming to 'transactions' topic...")
    published_count = 0

    try:
        for tx in df.to_dict(orient="records"):
            publish_transaction(tx)
            published_count += 1

            if published_count % 1000 == 0 or published_count == total_records:
                logger.info(f"Streamed {published_count:,}/{total_records:,} transactions.")

            time.sleep(random.uniform(*delay_range))

    except KeyboardInterrupt:
        logger.info(f"Streaming halted by user after {published_count:,} transactions.")
    finally:
        logger.info("Flushing Kafka producer buffer...")
        remaining = flush_producer(timeout=10.0) or 0
        if remaining > 0:
            logger.warning(f"{remaining} messages remaining in buffer.")
        else:
            logger.info("All transactions successfully published and flushed.")

        if feedback_thread is not None and feedback_thread.is_alive():
            logger.info("Waiting for delayed feedback simulator thread to finish...")
            feedback_thread.join()


if __name__ == "__main__":
    sample_txn_gen(limit=50_000)

# Real-Time Fraud Detection System

## Project Overview

This system implements a complete end-to-end fraud detection pipeline that processes financial transactions in real-time using Apache Kafka, applies machine learning-based fraud detection, and maintains a feedback loop for model evaluation and improvement.

## Architecture

The system follows this data flow:

```
PaySim synthetic transaction data
        |
        v
Transaction Simulator --> Kafka Broker --> Stream Processor
                                |          |
                                |          v
                                |          Feature Engineering
                                |          |
                                |          v
                                |          Random Forest Model
                                |          |
                                v          v
                        PostgreSQL <-- Prediction Storage
                                |
                                v
                        Kafka Feedback Topic
                                |
                                v
                        Feedback Consumer
                                |
                                v
                        Fraud Alert Updates
                                |
                                v
                        PostgreSQL (Feedback)
```

## Completed Components

### 1. Data Pipeline

#### Transaction Ingestion (`src/fraud_detection/simulator/txn_generator.py`)
- Loads test split (last 15%) transaction data from PaySim dataset
- Assigns unique transaction IDs compatible with PostgreSQL
- Shuffles transactions for realistic streaming simulation
- Strips target leakage columns (`isFraud`, `isFlaggedFraud`) before streaming

#### Feedback Generation (`src/fraud_detection/simulator/feedback_generator.py`)
- Implements delayed feedback simulation
- Posts ground-truth labels 30 seconds after initial transaction streaming
- Ensures labels are not visible to the model during prediction

### 2. Kafka Streaming Layer

#### Producer (`src/fraud_detection/streaming/producer.py`)
- Publishes transactions to Kafka `transactions` topic
- Configurable bootstrap servers (default: `localhost:9092`)
- Asynchronous message delivery with acknowledgments
- Micro-batching support for efficiency

#### Consumer (`src/fraud_detection/streaming/consumer.py`)
- **FraudStreamConsumer** class for real-time transaction processing
- Micro-batch processing (configurable batch size and timeout)
- Feature engineering integration
- PostgreSQL insertion with fraud alert generation

#### Feedback Producer (`src/fraud_detection/streaming/feedback_producer.py`)
- Publishes delayed ground-truth feedback to `feedbacks` topic

#### Feedback Consumer (`src/fraud_detection/streaming/feedback_consumer.py`)
- **FeedbackConsumer** class for processing actual fraud labels
- Compares predictions against ground truth
- Updates fraud alert statuses to `CONFIRMED_FRAUD` or `FALSE_POSITIVE`
- Reports model evaluation metrics (TP, TN, FP, FN, accuracy)
- Configurable processing delay (default: 6ms between feedbacks)

### 3. Feature Engineering (`src/fraud_detection/data/preprocess.py`)
The preprocessing pipeline creates 18 engineered features:

- **Temporal Features**: `hour_of_day`, `day_of_month`, `log_amount`
- **Transaction Features**: `amount_range`, `balanceDrainedRatio`, `is_merchant_destination`
- **Destination Features**: `dest_txn_count`, `dest_unique_senders`, `dest_avg_amount`, `dest_total_amount`
- **Categorical Encoding**: One-hot encoded transaction types (`type_CASH_IN`, `type_CASH_OUT`, `type_DEBIT`, `type_PAYMENT`, `type_TRANSFER`)

### 4. Database Layer

#### PostgreSQL Schema
The system uses a normalized schema with foreign key relationships:

- **transactions**: Raw transaction data
- **predictions**: Model outputs with fraud probability
- **fraud_alerts**: High-risk transaction alerts
- **transaction_feedback**: Ground-truth labels for evaluation
- **feedback_buffer**: Temporary storage for delayed feedback (PENDING/CONSUMED status)

#### Repositories
- `txn_repository.py`: Transaction insertion
- `prediction_repository.py`: Prediction storage
- `fraud_alert_repository.py`: Alert insertion and updates
- `feedback_repository.py`: Feedback storage
- `feed_buffer_repository.py`: Buffer operations with status tracking

### 5. Machine Learning Model

#### Model Artifacts (`artifacts/model/`)
- `random_forest_classifier.joblib`: Trained Random Forest model (100 estimators)
- `baseline_logistic_regression.joblib`: Baseline classifier for comparison

#### Prediction Service (`src/fraud_detection/models/predict.py`)
- Loads model from artifacts directory
- Supports probability-based predictions
- Generates unique prediction IDs

#### Model Performance (from `random_forest_metadata.json`)
- **Validation F1-Score**: 0.9617, ROC-AUC: 1.0
- **Test F1-Score**: 0.9676, ROC-AUC: 1.0
- **Precision**: 99.79% (only 8 false positives out of test set)
- **Recall**: 93.91%

#### Model Threshold
- Default threshold: 0.5 for binary classification
- Configurable threshold in consumer

## Performance Metrics

Based on pipeline test runs:

| Test | Transactions | Processing Time | Avg txn Processing | Notes |
|------|--------------|-----------------|-------------------|-------|
| Test 1 | 50,000 | 5 min 38 sec | **0.285 sec/txn** | Avg time from txn to prediction |
| Test 2 | 50,000 | 9 min 25 sec | **0.426 sec/txn** | With 6ms delay between feedbacks |

**Transaction Throughput**: 
- The system can process transactions at average speeds between 0.28-0.43 seconds per transaction
- Higher throughput achieved with larger batch sizes (500 vs 100)
- Processing speed is affected by feature engineering and model inference time

**Feedback Processing**:
- With configurable delay (default 6ms between feedbacks)
- Buffer cleanup ensures PENDING/CONSUMED status tracking
- Thread-safe database operations with SQLAlchemy

## Project Structure

```
fraud-detection-system/
├── artifacts/
│   ├── metadata/random_forest_metadata.json  # Model specifications & metrics
│   └── model/                                  # Trained model artifacts
│       ├── random_forest_classifier.joblib
│       └── baseline_logistic_regression.joblib
├── data/
│   ├── raw/                                    # PaySim dataset
│   └── processed/                              # Preprocessed data
├── notebooks/                                  # Data exploration & model development
│   ├── paysim_eda.ipynb                       # Exploratory data analysis
│   ├── model_baseline.ipynb                   # Baseline models
│   └── randomForest_model.ipynb               # Final model
├── src/fraud_detection/
│   ├── data/                                   # Data loading & preprocessing
│   ├── database/                               # Database connections & repositories
│   ├── models/                                 # Model loading & prediction
│   ├── simulator/                              # Transaction & feedback generators
│   └── streaming/                              # Kafka producers & consumers
├── tests/
│   └── pipeline_test_logs.md                    # Pipeline test results
└── README.md
```

## Development Status

**The pipeline is fully implemented and operational.** The system successfully:

- ✅ Receives transactions and feedback through Kafka producers
- ✅ Processes messages via consumers with preprocessing
- ✅ Performs real-time fraud prediction using the Random Forest model
- ✅ Stores transactions, predictions, and fraud alerts in PostgreSQL
- ✅ Processes delayed feedback and updates alert statuses
- ✅ Tracks model performance metrics (TP, TN, FP, FN, accuracy)
- ✅ Properly handles threading, SQLAlchemy batch operations, and buffer cleanup

**Current Phase**: Development in progress with ongoing experiments documented in Jupyter notebooks. Most exploratory data analysis and model optimization has been completed.

## Usage

### Start Kafka Broker
```bash
# Ensure Kafka are running
```

### Start Consumers (in separate terminals)
```bash
# Transaction consumer (processes transactions, makes predictions)
python -m src.fraud_detection.streaming.consumer

# Feedback consumer (processes ground truth labels)
python -m src.fraud_detection.streaming.feedback_consumer
```

### Start Transaction Streaming
```bash
# Stream transactions to Kafka (simulates real-time data)
python -m src.fraud_detection.simulator.txn_generator
```

### Database Configuration
Set environment variables for PostgreSQL connection:
```bash
export DB_HOST=localhost
export DB_PORT=5432
export DB_USER=postgres
export DB_PASSWORD=your_password
export DB_NAME=fraud_db
```

## Key Design Decisions

1. **Target Leakage Prevention**: Ground-truth fraud labels are extracted before streaming and only sent as delayed feedback, preventing model contamination.

2. **Micro-batching**: Both consumers use configurable batch sizes (default: 100 transactions, 100 feedbacks) and timeouts (default: 1/2 seconds) for efficient processing.

3. **Foreign Key Relationships**: Predictions require valid transactions, and fraud alerts require valid predictions, ensuring data integrity.

4. **Buffer Status Tracking**: The `feedback_buffer` table tracks feedback through PENDING → CONSUMED lifecycle, enabling proper cleanup on shutdown.

5. **Configurable Processing Delay**: The FeedbackConsumer supports configurable delays between processing individual feedbacks to simulate realistic processing times.

## Inspirations

For deeper insights into the implementation details, please inspect the project folder structure and the Jupyter notebooks in the `notebooks/` directory.

---

*This project is under active development. Contributions and suggestions are welcome.*
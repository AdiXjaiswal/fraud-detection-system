# Real-Time Fraud Detection System

## Project objective

Build an end-to-end, production-style fraud detection prototype using the [PaySim mobile-money transaction dataset](https://www.kaggle.com/datasets/ealaxi/paysim1). The first milestone prioritizes the backend data pipeline, model-serving API, and a basic operational dashboard. A richer Streamlit application and advanced MLOps capabilities can follow after the 8-day sprint.

The system should demonstrate this flow:

``` text
PaySim historical data
        |
        v
Kaggle: exploration, baseline training, model evaluation
        |
        v
Exported model + preprocessing artifacts
        |
        v
Local transaction simulator --> Kafka --> Stream processor
                                      |          |
                                      |          v
                                      |     Feature preparation
                                      |          |
                                      |          v
                                      |      FastAPI + model
                                      |          |
                                      v          v
                                PostgreSQL <-- prediction log
                                      |
                                      v
                           Basic monitoring dashboard

Synthetic event ground truth --> delayed feedback simulator
                                      |
                                      v
                           Evaluation / monitoring tables
```

**Time budget:** 3--4 hours per day, 8 core days (approximately 24--32 hours). This is a focused MVP sprint, not a claim that every production concern can be completed in eight days.

## Deliverables:
- Load and understand PaySim data; document its schema and limitations.
- Create a reproducible data preparation pipeline and a leakage-safe baseline model.
- Save the trained model and preprocessing configuration as versioned artifacts.
- Run a local Kafka broker and publish transaction events from a simulator.
- Consume events, score them through a FastAPI inference service, and persist predictions.
- Store raw events, prediction records, and delayed feedback in PostgreSQL.
- Provide API endpoints for health checks, single-transaction scoring, and prediction retrieval.
- Provide a basic dashboard or API-backed monitoring view for transaction volume, flagged transactions, and prediction outcomes.
- Demonstrate delayed ground-truth feedback without exposing labels to the model.
- Document setup, architecture, assumptions, and a working end-to-end demo.

## What is being completed
- EDA is completed and all the information and findings are stored in a [data_dictionary.md](fraud-detection-system/data/data_dictionary.md)
import json
import os
import numpy as np
import pandas as pd
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)

from fraud_detection.data.load_data import load_splitted_data
from fraud_detection.models.predict import get_prediction

# Project root for resolving data/artifact paths
_PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), os.pardir, os.pardir, os.pardir)
)


def compute_metrics(y_true, y_pred, y_prob=None, threshold=0.5):
    """
    Computes key performance metrics for fraud detection:
    - Precision, Recall, F1-Score
    - False Positive Rate (FPR)
    - Confusion Matrix (TP, FP, TN, FN)
    - PR-AUC (Average Precision Score) and ROC-AUC (when probabilities are provided)
    """
    cm = confusion_matrix(y_true, y_pred)
    tn, fp, fn, tp = cm.ravel()

    fpr = (fp / (fp + tn)) if (fp + tn) > 0 else 0.0
    precision = precision_score(y_true, y_pred, zero_division=0)
    recall = recall_score(y_true, y_pred, zero_division=0)
    f1 = f1_score(y_true, y_pred, zero_division=0)

    pr_auc = average_precision_score(y_true, y_prob) if y_prob is not None else None
    roc_auc = roc_auc_score(y_true, y_prob) if y_prob is not None else None

    metrics = {
        "Threshold": round(float(threshold), 6),
        "Precision": round(float(precision), 4),
        "Recall": round(float(recall), 4),
        "F1-Score": round(float(f1), 4),
        "PR-AUC": round(float(pr_auc), 4) if pr_auc is not None else None,
        "ROC-AUC": round(float(roc_auc), 4) if roc_auc is not None else None,
        "FPR (%)": round(float(fpr * 100), 4),
        "TP": int(tp),
        "FP": int(fp),
        "TN": int(tn),
        "FN": int(fn),
    }

    return metrics, cm


def evaluate_model(data_path=None, model_path=None, threshold=None):
    if data_path is None:
        data_path = os.path.join(_PROJECT_ROOT, "data", "processed", "cleaned_data.csv")
    if model_path is None:
        model_path = os.path.join(
            _PROJECT_ROOT, "artifacts", "model", "baseline_logistic_regression.joblib"
        )

    # Loading only test data
    print("[INFO] Loading only Test split")
    df = load_splitted_data(data_path, split="test")

    # Separated features and target variable
    X_test = df.drop(columns=["isFraud"])
    y_test = df["isFraud"]
    print(f"[INFO] Test dataset shape: {X_test.shape}, Fraud cases: {int(y_test.sum())}")

    # Feature adjustments specific to baseline model
    if "baseline" in model_path:
        if "amount_range" in X_test.columns:
            X_test = X_test.drop(columns=["amount_range"])
            print("[INFO] Dropped categorical column 'amount_range'")

        if (
            "is_merchant_destination" in X_test.columns
            and X_test["is_merchant_destination"].dtype == bool
        ):
            X_test["is_merchant_destination"] = X_test[
                "is_merchant_destination"
            ].astype(int)
            print("[INFO] Converted 'is_merchant_destination' to integer")

    # If threshold is not specified, check metadata for tuned threshold or default to 0.5
    if threshold is None:
        metadata_path = os.path.join(
            _PROJECT_ROOT, "artifacts", "metadata", "baseline_metadata.json"
        )
        if os.path.exists(metadata_path):
            try:
                with open(metadata_path, "r") as f:
                    meta = json.load(f)
                    threshold = meta.get("selected_threshold", 0.5)
                    print(f"[INFO] Loaded selected threshold from metadata: {threshold:.6f}")
            except Exception:
                threshold = 0.5
        else:
            threshold = 0.5

    # Get predicted probabilities for PR-AUC / ROC-AUC and thresholding
    try:
        y_prob = get_prediction(X_test, model_path=model_path, return_proba=True)
        y_pred = (y_prob >= threshold).astype(int)
    except Exception:
        # Fallback to standard binary predictions if probabilities cannot be generated
        y_prob = None
        y_pred = get_prediction(X_test, model_path=model_path, return_proba=False)

    # Compute metrics
    metrics, cm = compute_metrics(y_test, y_pred, y_prob=y_prob, threshold=threshold)

    # Display results
    print("\n" + "=" * 55)
    print(f"  MODEL EVALUATION RESULTS (Threshold = {metrics['Threshold']})")
    print("=" * 55)
    print(f"Precision  : {metrics['Precision']:.4f}")
    print(f"Recall     : {metrics['Recall']:.4f}")
    print(f"F1-Score   : {metrics['F1-Score']:.4f}")
    if metrics["PR-AUC"] is not None:
        print(f"PR-AUC     : {metrics['PR-AUC']:.4f}")
    if metrics["ROC-AUC"] is not None:
        print(f"ROC-AUC    : {metrics['ROC-AUC']:.4f}")
    print(f"FPR (%)    : {metrics['FPR (%)']:.4f}%")
    print("-" * 55)
    print("Confusion Matrix:")
    print(f"  TN: {metrics['TN']:,}  |  FP: {metrics['FP']:,}")
    print(f"  FN: {metrics['FN']:,}  |  TP: {metrics['TP']:,}")
    print("-" * 55)

    return metrics
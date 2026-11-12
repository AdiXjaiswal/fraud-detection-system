# Baseline Model Documentation: Logistic Regression

## 1. Overview & Objective
This document outlines the design, implementation, and evaluation of the Day 2 baseline model for the Real-Time Fraud Detection System using the PaySim transaction dataset.

The baseline model provides an interpretable benchmark against which subsequent tree-based models (LightGBM, XGBoost, CatBoost) and neural approaches will be measured.

---

## 2. Methodology & Design Decisions

### 2.1 Imbalance Strategy
* **Class Ratio**: Out of 6,362,620 transactions, only 8,213 are fraudulent (~0.129% base rate, or ~1 fraud per 774 legitimate events).
* **Strategy Selected**: Cost-sensitive weighting via `class_weight='balanced'`.
* **Mathematical Rationale**:
  $$w_j = \frac{N}{K \cdot N_j}$$
  Penalizes minority-class (fraud) classification errors $\approx 775\times$ more heavily in the logistic loss objective. This forces the optimization solver to discover the fraud boundary without discarding millions of legitimate records (undersampling) or creating artificial synthetic vectors (SMOTE).

### 2.2 Leakage-Free Chronological Splitting
Financial transactions occur over time; shuffling records leaks future behavior back into historical baselines. We implement a strict temporal split using PaySim's simulated `step` (1 step = 1 hour):

| Split | Proportion | Rows | Step Range | Fraud Count | Fraud Rate (%) |
|---|---|---|---|---|---|
| **Train** | 70% | 4,453,834 | 1 – 323 | 3,643 | 0.0818% |
| **Validation** | 15% | 954,393 | 323 – 378 | 562 | 0.0589% |
| **Test** | 15% | 954,393 | 378 – 743 | 4,008 | 0.4200% |

* **Training Set**: Used exclusively to fit the scaler and model weights.
* **Validation Set**: Used exclusively to tune the operational threshold.
* **Test Set**: Completely untouched until the final locked-model evaluation to measure prospective generalization.

### 2.3 Feature Preprocessing Pipeline
* **Continuous Features**: Scaled using `StandardScaler` to prevent numerical instability and solver divergence (`ConvergenceWarning` in L-BFGS).
* **Encapsulation**: Scaler and classifier are wrapped in a Scikit-Learn `Pipeline`. The scaler is fitted **only on `X_train`**.
* **Features Included (18 total)**:
  `step`, `amount`, `oldbalanceOrg`, `oldbalanceDest`, `hour_of_day`, `day_of_month`, `log_amount`, `balanceDrainedRatio`, `is_merchant_destination`, `dest_txn_count`, `dest_unique_senders`, `dest_avg_amount`, `dest_total_amount`, `type_CASH_IN`, `type_CASH_OUT`, `type_DEBIT`, `type_PAYMENT`, `type_TRANSFER`.
* **Excluded**: `isFlaggedFraud` (rule flag / potential leakage), `nameOrg` & `nameDest` (raw IDs dropped in preprocessing), `amount_range` (categorical string redundant with `log_amount`).

---

## 3. Threshold Selection on Validation Data

### 3.1 The Problem with the Default Threshold (0.50)
Because `class_weight='balanced'` assigns $\sim 775\times$ weight to positive samples, the model's predicted probabilities reflect an artificially balanced 50/50 prior rather than the actual 0.13% population frequency. 
At the default threshold of $0.50$:
* **Validation FPR**: **4.54%** ($\mathbf{43,299}$ false alarms).
* **Validation Precision**: **1.17%** (only 1 out of every 85 alerts is a real fraud).
In a commercial banking environment, this false alarm volume would paralyze compliance teams and severely degrade user experience.

### 3.2 Selected Operating Threshold ($T^*$)
By sweeping candidate cutoffs along the Validation set's Precision-Recall curve to maximize the $F_1$-score:
* **Selected Threshold ($T^*$)**: **0.999992**
* **Validation $F_1$-Score at $T^*$**: **0.3139**
* **Validation Precision at $T^*$**: **0.4731** (up from 0.0117)
* **Validation Recall at $T^*$**: **0.2349**
* **Validation False Positives**: **147** (reduced by **99.66%** from 43,299)
* **Validation FPR**: **0.0154%**

---

## 4. Final Evaluation Results (Test Set)

Evaluating the pipeline on the held-out Test set (Steps 378–743) using the locked threshold derived from the validation set:

| Evaluation Partition | Threshold | Precision | Recall | F1-Score | PR-AUC | False Positives | False Negative | FPR (%) |
|---|---|---|---|---|---|---|---|---|
| **Validation (Default)** | 0.5000 | 0.0117 | 0.9128 | 0.0231 | 0.1920 | 43,299 | 49 | 4.5395% |
| **Validation (Tuned $T^*$)** | **0.999992** | **0.4731** | **0.2349** | **0.3139** | **0.1920** | **147** | **430** | **0.0154%** |
| **Test (Default)** | 0.5000 | 0.0858 | 0.8802 | 0.1563 | 0.4526 | 37,600 | 480 | 3.9563% |
| **Test (Tuned $T^*$)** | **0.999992** | **0.9418** | **0.2505** | **0.3957** | **0.4526** | **62** | **3,004** | **0.0065%** |

### Test Confusion Matrix (Tuned Threshold $T^*$):
```
                 Predicted Non-Fraud    Predicted Fraud
Actual Non-Fraud       950,323 (TN)            62 (FP)
Actual Fraud             3,004 (FN)         1,004 (TP)
```

---

## 5. Model Interpretability & Coefficients

Standardized logistic coefficients reveal the relative impact on transaction fraud log-odds:

| Feature | Coefficient ($\beta$) | Odds Ratio ($\exp(\beta)$) | Interpretation |
|---|---|---|---|
| `balanceDrainedRatio` | +0.6724 | 1.9589 | High drain of originating balance strongly indicates fraud. |
| `type_TRANSFER` | +0.5147 | 1.6731 | Wire transfers are a primary mechanism for fraud attacks. |
| `type_CASH_OUT` | +0.4285 | 1.5350 | Cash-outs represent immediate money siphoning. |
| `amount` | +0.3190 | 1.3758 | Higher amounts correlate with higher fraud probability. |
| `oldbalanceDest` | -0.4812 | 0.6180 | Destinations with pre-existing high balances are less risky. |
| `dest_txn_count` | -0.3840 | 0.6811 | Established destination accounts reduce fraud likelihood. |

---

## 6. Exported Artifacts

* **Pipeline Artifact**: `artifacts/model/baseline_logistic_regression.joblib`
* **Metadata Specification**: `artifacts/metadata/baseline_metadata.json`


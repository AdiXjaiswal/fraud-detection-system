# Data Dictionary & Exploratory Data Analysis (EDA) Report

This document serves as the comprehensive data dictionary and analytical reference for the **PaySim Synthetic Financial Dataset** used in the Fraud Detection System. It summarizes all data definitions, statistical distributions, exploratory findings, and engineered features developed in [`notebooks/paysim_eda.ipynb`](../notebooks/paysim_eda.ipynb).

---

## 1. Dataset Overview

* **Source**: PaySim Synthetic Financial Dataset (Simulating mobile money transactions based on sample financial logs).
* **Location**: `data/raw/pay_sim_data.csv`
* **Total Records**: `6,362,620` rows
* **Total Columns**: `11` raw columns
* **In-Memory Size**: `~534.0 MB`
* **Missing Values**: `0` (no missing/NaN values across any column)
* **Duplicate Records**: `0` exact duplicate rows

---

## 2. Raw Data Dictionary

| Column Name | Raw Dtype | Description | Value Range / Constraints | Role in Modeling |
| :--- | :--- | :--- | :--- | :--- |
| `step` | `int64` | Maps a unit of time in the real world. 1 step equals 1 hour. Total simulation spans 31 days. | `1` to `743` (hours) | Temporal Feature |
| `type` | `object` (`str`) | Type of financial transaction. | 5 categories: `CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER` | Categorical Feature |
| `amount` | `float64` | Transaction amount in local currency. | `0.00` to `92,445,516.64` (Mean: ~`179,861.90`, Median: ~`74,871.94`) | Numerical Feature (Right-skewed) |
| `nameOrig` / `nameOrg` | `object` (`str`) | Unique identifier for customer originating/initiating the transaction. | Starts with `C` followed by ID digits (e.g., `C1231006815`) | Identifier / Behavioral Aggregation |
| `oldbalanceOrg` | `float64` | Initial balance of origin account before the transaction. | `0.00` to `59,585,040.37` | Numerical Feature |
| `newbalanceOrig` / `newbalanceOrg` | `float64` | Customer balance of origin account after the transaction. | `0.00` to `49,585,040.37` | Numerical Feature |
| `nameDest` | `object` (`str`) | Unique identifier for recipient account. Starts with `C` (Customer) or `M` (Merchant). | E.g., `M1979787155` or `C553264065` | Identifier / Categorical Type Indicator |
| `oldbalanceDest` | `float64` | Initial balance of recipient before transaction (0 for merchants). | `0.00` to `356,015,889.35` | Numerical Feature |
| `newbalanceDest` | `float64` | New balance of recipient after transaction (0 for merchants). | `0.00` to `356,179,278.92` | Numerical Feature |
| `isFraud` | `int64` | Target label indicating whether transaction was fraudulent. | `0` (Legitimate) or `1` (Fraudulent) | **Target Variable** |
| `isFlaggedFraud` | `int64` | Rule-based legacy flag: marks attempts to transfer > `200,000` in a single transaction. | `0` (Not flagged) or `1` (Flagged) | Benchmark / Legacy Rule Comparison |

> **Column Renaming Note**: In the notebook, `nameOrig` was renamed to `nameOrg` and `newbalanceOrig` was renamed to `newbalanceOrg` for brevity.

---

## 3. Key Exploratory Data Analysis (EDA) Findings

### 3.1 Severe Class Imbalance
* **Legitimate (`isFraud = 0`)**: `6,354,407` transactions (**99.871%**)
* **Fraudulent (`isFraud = 1`)**: `8,213` transactions (**0.129%**)
* **Imbalance Ratio**: `1 : 773.70` (Majority to Minority)
* **ML Implication**: Accuracy is an uninformative metric (a baseline predicting all `0` achieves 99.87% accuracy). Modeling and evaluation must prioritize **PR-AUC (Precision-Recall Area Under Curve), F1-Score, and Recall**.

### 3.2 Transaction Type Restriction (Critical Attack Surface)
Fraud occurs **exclusively** in only 2 out of the 5 transaction types:
* `TRANSFER`: `4,097` frauds out of `532,909` total transfers (**0.769% fraud rate**).
* `CASH_OUT`: `4,116` frauds out of `2,237,500` total cash outs (**0.184% fraud rate**).
* `PAYMENT`, `CASH_IN`, `DEBIT`: **0 frauds** observed across all `3,592,211` transactions.
* **ML Implication**: The 2-step fraud pattern represents fraudsters transferring money from compromised accounts (`TRANSFER`) and immediately liquidating it through agents (`CASH_OUT`). Filtering the dataset to only `TRANSFER` and `CASH_OUT` drops over 56% of non-informative data and sharpens the fraud rate from 0.13% to ~0.30%.

### 3.3 Failure of Legacy Business Rule (`isFlaggedFraud`)
* Total transactions flagged by legacy rule: `16`
* Total actual frauds in dataset: `8,213`
* **Coverage**: The threshold-based rule catches only **0.19% of all fraud cases**, resulting in a **99.81% False Negative Rate**.
* All 16 flagged transactions were `TRANSFER` with amounts > 200,000 where recipient balances remained `0.0`.

### 3.4 Zero-Amount Transactions Anomaly
* Exactly `16` records have `amount == 0.0`.
* 100% of them are `isFraud == 1`, categorized as `CASH_OUT`, with `oldbalanceOrg == 0.0` and `newbalanceOrg == 0.0`.

### 3.5 Account Liquidation Pattern (The `newbalanceOrg == 0` Rule)
* When origin accounts commit fraud and have an initial balance (`oldbalanceOrg > 0`), fraudsters empty the account to zero (`newbalanceOrg == 0.0`) in **~99.5% of cases**.
* In legitimate transactions, accounts are rarely completely wiped out.

### 3.6 Balance Discrepancy & Unchanged Balances
* In **~48.7%** of fraud cases, either destination or origin balances remain unchanged (`oldbalanceDest == newbalanceDest` or `oldbalanceOrg == newbalanceOrg`).
* Fraudsters frequently route stolen funds into accounts with zero recorded balance history (`oldbalanceDest == 0.0` and `newbalanceDest == 0.0`).

### 3.7 Temporal & Diurnal Patterns
* `step` values span `1` to `743` hours (31 days).
* Normal transaction volume exhibits strong human diurnal rhythm (surges during working/daytime hours and drops during nighttime 0:00 - 6:00).
* Fraudulent operations do not sleep: fraud counts remain relatively constant 24/7.
* As a result, the **fraud rate spikes significantly during nighttime and early morning hours** due to lower legitimate transaction volume.
* Specific simulation hours (steps `523`, `387`, `501`, `730`, `425`) experienced 100% fraud rates.

### 3.8 Amount Range Risk Stratification
Binning transactions reveals a direct non-linear surge in fraud probability as amounts grow:
* `0 - 100K`: Fraud rate < `0.1%`
* `100K - 500K`: Fraud rate ~ `0.15%`
* `500K - 1M`: Fraud rate ~ `0.55%`
* `1M - 5M`: Fraud rate ~ `4.5%`
* `5M - 10M`: Fraud rate ~ `27.5%`
* `10M+`: Fraud rate ~ `0.0%`

### 3.9 Account Characteristics (Origin vs. Destination)
* **Merchant Exclusivity**: Merchants (`M...`) never originate transactions (`nameOrg` starting with `M` is 0) and never receive fraud (`0` frauds in `2,151,495` merchant destination transactions).
* **Customer-to-Customer (C2C)**: 100% of fraud is strictly C2C.
* **Single-Use Origin Accounts**: Origin accounts in fraud transactions are practically single-use (almost all have count = 1). Fraudsters compromise an account, drain it once, and abandon it.
* **Destination Account Repetition**: 8,125 destination accounts receive 1 fraud transaction; 44 destination accounts receive 2 fraud transactions. None receive $\ge 3$.

---

## 4. Engineered Feature Dictionary

Based on the EDA discoveries, the following features were engineered in [`notebooks/paysim_eda.ipynb`](../notebooks/paysim_eda.ipynb):

| Feature Name | Type | Formula / Logic | Intuition & Fraud Signal |
| :--- | :--- | :--- | :--- |
| `hour_of_day` | `int64` | `step % 24` | Captures the 24-hour daily cycle (0 to 23). Fraud rate spikes at night. |
| `day_of_month` | `int64` | `(step // 24) + 1` | Calendar day of transaction across the 31-day simulation. |
| `amount_range` | `category` | `pd.cut(amount, bins=[0, 500, ..., 10M, inf])` | Stratifies transaction amount into defined risk tiers. |
| `log_amount` | `float64` | `np.log1p(amount)` | Normalizes severe right-skewness of raw transaction amounts for linear/distance models. |
| `org_balance_error` | `float64` | `newbalanceOrg + amount - oldbalanceOrg` | Accounting discrepancy at origin. Legitimate transactions should equal 0. Non-zero indicates balance anomalies. |
| `dest_balance_error` | `float64` | `oldbalanceDest + amount - newbalanceDest` | Accounting discrepancy at destination. Significant deviation from 0 observed in mule accounts. |
| `balanceDrainedRatio` | `float64` | `amount / oldbalanceOrg` (when `oldbalanceOrg > 0`, else `0`) | Measures proportion of available funds transferred. Values $\ge 1.0$ indicate account liquidation. |
| `org_balance_unchanged` | `bool` / `int` | `oldbalanceOrg == newbalanceOrg` | Flags anomalous transactions where origin balance did not alter after transaction. |
| `dest_balance_unchanged`| `bool` / `int` | `oldbalanceDest == newbalanceDest` | Flags transactions where destination balance did not reflect incoming funds. |
| `is_merchant_dest` | `int8` | `nameDest.str.startswith('M').astype(int)` | Deterministic rule indicator (if 1, probability of fraud is 0.0%). |
| `dest_txn_count` | `int64` | Historical cumulative count of transactions received by destination. | Detects destination velocity and account maturity (prior to current record). |
| `dest_unique_senders` | `int64` | Historical cumulative unique senders to destination. | Mule accounts often receive money from multiple distinct compromised accounts. |
| `dest_avg_amount` | `float64` | Historical average amount received by destination. | Captures normal baseline inflow profile for destination. |
| `type_CASH_IN` | `int` | One-hot encoded transaction type. | Safe transaction indicator (0% fraud). |
| `type_CASH_OUT` | `int` | One-hot encoded transaction type. | High-risk liquidation step (50% of all frauds). |
| `type_DEBIT` | `int` | One-hot encoded transaction type. | Safe transaction indicator (0% fraud). |
| `type_PAYMENT` | `int` | One-hot encoded transaction type. | Safe transaction indicator (0% fraud). |
| `type_TRANSFER` | `int` | One-hot encoded transaction type. | High-risk funds diversion step (50% of all frauds). |

---

## 5. Summary of Correlation & Feature Relationships

* **Raw Linear Correlation**: Pearson correlation between raw attributes (`amount`, `oldbalanceOrg`, etc.) and `isFraud` was close to `0.00` due to extreme class imbalance (99.87% zeros).
* **Engineered Feature Impact**:
  * Strong correlation with fraud emerges from `balanceDrainedRatio`, `type_TRANSFER`, `type_CASH_OUT`, and `org_balance_error`.
  * Negative association with `type_PAYMENT`, `type_CASH_IN`, and `is_merchant_dest`.
  * Confirms tree-based non-linear algorithms (XGBoost, LightGBM, CatBoost) are ideally suited for capturing complex balance discrepancy interactions.
<!--
---

 ## 6. Recommendations for Modeling Pipeline

1. **Scope Filtering**: Filter dataset to `type.isin(['TRANSFER', 'CASH_OUT'])` to remove non-fraud transaction noise and accelerate training.
2. **Handling High Cardinality Identifiers**: Exclude raw account IDs (`nameOrg`, `nameDest`) from direct one-hot/label encoding; leverage historical aggregate features (`dest_txn_count`, `dest_unique_senders`, `dest_avg_amount`).
3. **Data Leakage Prevention**: Ensure time-based splitting (`step`-based train/test split) rather than random shuffle split, mimicking real-world prospective fraud deployment.
4. **Metric Prioritization**: Avoid `accuracy` and `ROC-AUC`. Optimize for **PR-AUC (Average Precision)**, **Recall@FPR < 1%**, and **F1-Score**.
5. **Class Imbalance Handling**: Use `scale_pos_weight` in XGBoost/LightGBM, focal loss, or strategic undersampling of majority non-fraud transactions. -->


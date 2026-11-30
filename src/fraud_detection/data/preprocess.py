import os
import pandas as pd
import numpy as np
from fraud_detection.data.load_data import data_loader

def create_temporal_features(df):
    # temporal data
    df['hour_of_day'] = df['step'] % 24
    df['day_of_month'] = (df['step'] // 24) + 1
    print("[INFO] Created Temporal features")


def create_transaction_features(df):
    # amount related
    bins = [0, 500, 1000, 5000, 10000, 50000, 100000, 500000, 1000000, 5000000, 10000000, np.inf]
    labels = [
        '0-500', '500-1K', '1K-5K', '5K-10K',
        '10K-50K', '50K-100K', '100K-500k',
        '500k-1M', '1M-5M', '5M-10M', '10M+'
    ]
    df['amount_range'] = pd.cut(
        df['amount'],
        bins=bins,
        labels=labels,
        include_lowest=True
    )

    # log transformed amount
    df['log_amount'] = np.log1p(df['amount'])

    # Account Liquidation ratio
    df['balanceDrainedRatio'] = np.where(
        df['oldbalanceOrg'] > 0, 
        df['amount'] / df['oldbalanceOrg'], 
        0
    )

    # Whether destination is a merchant
    df['is_merchant_destination'] = df['nameDest'].str.startswith('M')
    print("[INFO] Created Txns features")


def create_balance_features(df):
    # Balance unchanged
    df['org_balance_unchanged'] = df['oldbalanceOrg'] == df['newbalanceOrg']
    # df['dest_balance_unchanged'] = df['oldbalanceDest'] == df['newbalanceDest']

    # Balance Error (Discrepancy feature)
    df['org_balance_error'] = df['newbalanceOrg'] + df['amount'] - df['oldbalanceOrg']
    # df['dest_balance_error'] = df['oldbalanceDest'] + df['amount'] - df['newbalanceDest']
    print("[INFO] Created Balance features")


def create_destination_features(df):
    # Historical transactions received by destination
    dest = df["nameDest"].to_numpy()
    sender = df["nameOrg"].to_numpy()
    amount = df["amount"].to_numpy(dtype=np.float64)

    n = len(df)

    dest_txn_count = np.zeros(n, dtype=np.int64)
    dest_unique_senders = np.zeros(n, dtype=np.int64)
    dest_avg_amount = np.zeros(n, dtype=np.float64)
    dest_total_amount = np.zeros(n, dtype=np.float64)

    dest_history = {}

    for i in range(n):
        d = dest[i]
        s = sender[i]
        a = amount[i]

        if d not in dest_history:
            dest_history[d] = [0, set(), 0.0]

        history = dest_history[d]
        count = history[0]

        dest_txn_count[i] = count
        dest_unique_senders[i] = len(history[1])
        dest_total_amount[i] = history[2]

        if count > 0:
            dest_avg_amount[i] = history[2] / count

        history[0] += 1
        history[1].add(s)
        history[2] += a

    df["dest_txn_count"] = dest_txn_count
    df["dest_unique_senders"] = dest_unique_senders
    df["dest_avg_amount"] = dest_avg_amount
    df["dest_total_amount"] = dest_total_amount  # sum of amount received from previous txns
    print("[INFO] Created Destination features")


def encode_categorical_features(df):
    df = pd.get_dummies(df, columns=['type'], dtype=int)
    print("[INFO] Encoded Categorical features")
    return df


def drop_unnecessary_columns(df):
    drop_cols = {'nameOrg', 'nameDest', 'isFlaggedFraud', 'newbalanceOrg', 'newbalanceDest'}
    df = df.drop(columns=drop_cols, errors='ignore')
    print("[INFO] Dropped not imp cols")
    return df


def save_processed_data(df, output_path):
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    print("Processed data saved to", output_path)


def preprocess_pipeline(df, output_path="data/processed/cleaned_data.csv"):
    df = df.rename(columns={
        "nameOrig": "nameOrg",
        "newbalanceOrig": "newbalanceOrg"
    })
    create_temporal_features(df)
    create_transaction_features(df)
    create_destination_features(df)
    # create_balance_features(df)
    
    df = encode_categorical_features(df)
    df = drop_unnecessary_columns(df)

    if output_path: save_processed_data(df, output_path)

    print("[INFO] Preprocessing done")
    return df


# if __name__ == "__main__":
#     raw_path = "data/raw/pay_sim_data.csv"
#     df = data_loader(raw_path)
#     if df is not None:
#         preprocess_pipeline(df)

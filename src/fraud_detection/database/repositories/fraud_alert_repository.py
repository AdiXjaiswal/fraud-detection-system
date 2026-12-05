from sqlalchemy import text
from fraud_detection.database.session import SessionLocal
from fraud_detection.database.connection import get_table_info

def insert_fraud_alerts(df):
    """Insert multiple fraud alert records into fraud_alerts table.

    Parameters
    ----------
    df : pd.DataFrame
        DataFrame with 'alert_id', 'prediction_id', 'transaction_id', and 'status' columns
    """
    query = text("""
        INSERT INTO fraud_alerts (
            alert_id, prediction_id,
            transaction_id, status
        )
        VALUES (
            :alert_id, :prediction_id,
            :transaction_id, :status
        )
        ON CONFLICT (alert_id) DO NOTHING
    """)

    # Convert DataFrame into a list of dictionaries
    alerts = df.to_dict(orient="records")

    with SessionLocal.begin() as session:
        for alert in alerts:
            session.execute(query, alert)

    print(f"[INFO] Inserted {len(alerts)} rows into 'fraud_alerts' table")
    return df['alert_id'].tolist()

def update_fraud_alerts(df):
    """Update fraud_alerts status for multiple rows.

    Parameters
    ----------
    df : pd.DataFrame
        DataFrame with 'transaction_id' and 'status' columns
    """
    query = text("""
        UPDATE fraud_alerts
        SET status = :status
        WHERE transaction_id = :transaction_id
    """)

    # Convert DataFrame into a list of dictionaries
    alerts = df.to_dict(orient="records")

    with SessionLocal.begin() as session:
        for alert in alerts:
            session.execute(query, alert)

    print(f"[INFO] Updated {len(alerts)} rows in 'fraud_alerts' table")
    return df['transaction_id'].tolist()

if __name__=="__main__":
    get_table_info("fraud_alerts")
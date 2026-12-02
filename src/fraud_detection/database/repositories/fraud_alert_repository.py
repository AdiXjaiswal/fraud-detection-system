from sqlalchemy import text
from fraud_detection.database.session import SessionLocal
from fraud_detection.database.connection import get_table_info

def insert_fraud_alerts(df):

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
    predictions = df.to_dict(orient="records")

    with SessionLocal.begin() as session:
        session.execute(query, predictions)

    print(f"[INFO] Insert {len(predictions)} into 'fraud_alerts' table")
    return df['alert_id']

def update_fraud_alerts(df):
    query = text("""
        UPDATE fraud_alerts
        SET status = :status
        WHERE transaction_id = :transaction_id
    """)

    # Convert DataFrame into a list of dictionaries
    predictions = df.to_dict(orient="records")

    with SessionLocal.begin() as session:
        session.execute(query, predictions)

if __name__=="__main__":
    get_table_info("fraud_alerts")
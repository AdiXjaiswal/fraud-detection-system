from sqlalchemy import text
from fraud_detection.database.session import SessionLocal
from fraud_detection.database.connection import get_table_info

def insert_predictions(df):

    query = text("""
        INSERT INTO predictions (
            prediction_id, transaction_id,
            predicted_label, fraud_probability,
            decision, model_version
        )
        VALUES (
            :prediction_id, :transaction_id,
            :predicted_label, :fraud_probability,
            :decision, :model_version
        )
        ON CONFLICT (prediction_id) DO NOTHING
    """)

    # Convert DataFrame into a list of dictionaries
    predictions = df.to_dict(orient="records")

    with SessionLocal.begin() as session:
        session.execute(query, predictions)

    print(f"[INFO] Insert {len(predictions)} into 'predictions' table")
    return df['prediction_id']

if __name__=="__main__":
    get_table_info("predictions")

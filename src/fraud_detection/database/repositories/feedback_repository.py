from sqlalchemy import text
from fraud_detection.database.session import SessionLocal
from fraud_detection.database.connection import get_table_info

def insert_feedbacks(df):
    """Insert multiple feedback records into transaction_feedback table.

    Parameters
    ----------
    df : pd.DataFrame
        DataFrame with 'feedback_id', 'transaction_id', and 'actual_label' columns
    """
    query = text("""
        INSERT INTO transaction_feedback (
            feedback_id,
            transaction_id,
            actual_label
        )
        VALUES (
            :feedback_id,
            :transaction_id,
            :actual_label
        )
        ON CONFLICT (feedback_id) DO NOTHING
    """)

    # Convert DataFrame into a list of dictionaries
    feedbacks = df.to_dict(orient="records")

    with SessionLocal.begin() as session:
        for feedback in feedbacks:
            session.execute(query, feedback)

    print(f"[INFO] Insert {len(feedbacks)} into 'transaction_feedback' table")
    return df['feedback_id'].tolist()


if __name__=="__main__":
    get_table_info("transaction_feedback")
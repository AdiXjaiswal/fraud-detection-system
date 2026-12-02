from sqlalchemy import text
from fraud_detection.database.session import SessionLocal


def insert_transaction(df):

    query = text("""
        INSERT INTO transactions (
            transaction_id, step, transaction_type, amount,
            name_org, old_balance_org, new_balance_org,
            name_dest, old_balance_dest, new_balance_dest
        )
        VALUES (
            :transaction_id, :step, :transaction_type, :amount,
            :name_org, :old_balance_org, :new_balance_org,
            :name_dest, :old_balance_dest, :new_balance_dest
        )
        ON CONFLICT (transaction_id) DO NOTHING
    """)

    # Convert DataFrame into a list of dictionaries
    transactions = df.to_dict(orient="records")

    with SessionLocal.begin() as session:
        session.execute(query, transactions)

    print(f"[INFO] Insert {len(transactions)} into 'transactions' table")
    return df['transaction_id']
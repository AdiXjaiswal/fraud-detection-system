import os

from dotenv import load_dotenv
import sqlalchemy as db
from sqlalchemy import create_engine, URL, text

load_dotenv()

DATABASE_URL = URL.create(
    drivername="postgresql+psycopg",
    username=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    host=os.getenv("DB_HOST"),
    port=int(os.getenv("DB_PORT", 5432)),
    database=os.getenv("DB_NAME"),
)

engine = create_engine(
    DATABASE_URL,
    pool_size=10,
    max_overflow=5,
    pool_pre_ping=True,
    echo=False
)


def test_connection():
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        print("Database connection successful!")

    except Exception as e:
        print(f"Database connection failed: {e}")
        raise

def tables_name():
    try:
        with engine.connect() as conn:
            res = conn.execute(text("""
                SELECT schemaname, tablename 
                FROM pg_catalog.pg_tables 
                WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
                ORDER BY schemaname, tablename;
            """))
            print(res.fetchall())

    except Exception as e:
        print(f"[ERROR]: {e}")
        raise

def get_table_info(table_name):
    try:
        with engine.connect() as conn:
            res = conn.execute(text(f"""
                SELECT 
                    COLUMN_NAME, 
                    DATA_TYPE
                FROM INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_NAME = '{table_name}'
            """))
            print(res.fetchall())
    except Exception as e:
        print(f"[ERROR]: {e}")
        raise


if __name__=="__main__":
    # test_connection()
    # tables_name()
    get_table_info('transaction_feedback')
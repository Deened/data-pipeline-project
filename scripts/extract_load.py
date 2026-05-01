import pandas as pd
from sqlalchemy import create_engine, text

# DATABASE CONFIG
DB_USER = "postgres"
DB_PASSWORD = "Masusu0613"
DB_HOST = "host.docker.internal"
DB_PORT = "5432"
DB_NAME = "transactions_db"

def etl_pipeline():

    # EXTRACT
    df = pd.read_csv("/opt/airflow/data/transactions.csv")

    # TRANSFORM
    df = df.dropna()
    df["transaction_time"] = pd.to_datetime(df["transaction_time"])
    df["transaction_date"] = df["transaction_time"].dt.date

    print("Data cleaned successfully")

    # LOAD
    engine = create_engine(
        f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    )

    # Drop table with CASCADE so dependent dbt views are removed first
    with engine.connect() as conn:
        conn.execute(text("DROP TABLE IF EXISTS transactions_raw CASCADE"))

    df.to_sql("transactions_raw", engine, if_exists="replace", index=False)

    print("Data loaded into PostgreSQL!")
    print(f"Rows inserted: {len(df)}")


if __name__ == "__main__":
    etl_pipeline()


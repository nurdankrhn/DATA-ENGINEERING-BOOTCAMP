import argparse
import re

import pandas as pd
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.types import Integer, Numeric, Text, DateTime


BASE_URL = (
    "https://raw.githubusercontent.com/"
    "erkansirin78/datasets/master/retail_db"
)

TARGET_SCHEMA = "staging"

PG_CONN_STR = (
    "postgresql+psycopg2://train@postgres:5432/traindb"
)

TABLE_TYPES = {
    "orders": {
        "order_id": Integer(),
        "order_date": DateTime(),
        "order_customer_id": Integer(),
        "order_status": Text(),
    },
    "order_items": {
        "order_item_name": Integer(),
        "order_item_order_id": Integer(),
        "order_item_product_id": Integer(),
        "order_item_quantity": Integer(),
        "order_item_sub_total": Numeric(12, 2),
        "order_item_product_price": Numeric(12, 2),
    },
    "products": {
        "product_id": Integer(),
        "product_category_id": Integer(),
        "product_name": Text(),
        "product_description": Text(),
        "product_price": Numeric(12, 2),
        "product_image": Text(),
    },
}


def to_snake_case(column_name):
    return re.sub(
        r"(?<!^)(?=[A-Z])", "_", column_name
    ).lower()


def load_csv_to_postgres(table_name):

    # 1. Extract
    csv_url = f"{BASE_URL}/{table_name}.csv"

    print(f"Reading CSV: {csv_url}")

    df = pd.read_csv(csv_url)

    # 2. Normalize column names
    df.columns = [
        to_snake_case(col) for col in df.columns
    ]

    if set(df.columns) != set(TABLE_TYPES[table_name]):
        raise ValueError(f"Unexpected columns: {df.columns.tolist()}")

    if df.empty:
        raise ValueError(f"Empty source file: {table_name}")

    if table_name == "orders":
        df["order_date"] = pd.to_datetime(df["order_date"])

    print(f"Extracted rows: {len(df)}")

    # 3. Connect to PostgreSQL
    engine = create_engine(
        PG_CONN_STR,
        connect_args={
            "passfile": "/home/ssh_train/.pgpass_hw1"
        }
    )

    try:
        with engine.begin() as conn:

            # Preserve existing table and view dependencies
            if inspect(conn).has_table(
                table_name, schema=TARGET_SCHEMA
            ):
                conn.execute(
                    text(
                        f"TRUNCATE TABLE "
                        f"{TARGET_SCHEMA}.{table_name}"
                    )
                )

                print("Existing table truncated.")

            # Create table if missing, then insert data
            df.to_sql(
                name=table_name,
                con=conn,
                schema=TARGET_SCHEMA,
                if_exists="append",
                index=False,
                dtype=TABLE_TYPES[table_name],
                method="multi",
                chunksize=1000,
            )

            row_count = conn.execute(
                text(
                    f"SELECT COUNT(*) "
                    f"FROM {TARGET_SCHEMA}.{table_name}"
                )
            ).scalar_one()

            if row_count != len(df):
                raise ValueError("Row count mismatch.")

        print(f"Target table: {TARGET_SCHEMA}.{table_name}")
        print(f"Loaded rows: {row_count}")
        print("Load completed successfully.")

    finally:
        engine.dispose()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "table_name",
        choices=["orders", "order_items", "products"]
    )

    args = parser.parse_args()

    load_csv_to_postgres(args.table_name)
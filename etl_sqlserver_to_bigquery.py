"""
ETL Pipeline: Tự động trích xuất dữ liệu từ SQL Server (EcommerceDB) và nạp lên Google Cloud BigQuery
Cấu hình sẵn cho Project: dataminning-511306, Dataset: data_1
"""

import sys
import pandas as pd
from google.cloud import bigquery
from google.oauth2 import service_account
from sqlalchemy import create_engine
from etl_data_cleaning import clean_dataframe

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8')
if hasattr(sys.stderr, 'reconfigure'):
    sys.stderr.reconfigure(encoding='utf-8')

# Cấu hình SQL Server Localhost
SQLALCHEMY_URL = (
    "mssql+pyodbc://localhost\\THEANH/EcommerceDB?"
    "driver=ODBC+Driver+18+for+SQL+Server&"
    "trusted_connection=yes&"
    "TrustServerCertificate=yes"
)

def query_dataframe(sql_query: str) -> pd.DataFrame:
    engine = create_engine(SQLALCHEMY_URL)
    try:
        with engine.connect() as connection:
            return pd.read_sql_query(sql_query, con=connection)
    finally:
        engine.dispose()

# Cấu hình GCP
PROJECT_ID = "dataminning-511306"
DATASET_ID = "data_1"
KEY_PATH = "service_account.json"

TABLES = [
    {
        "table_name": "sql_users",
        "sql": "SELECT user_id, full_name, email, phone_number, address, role, status, created_at, updated_at FROM users;",
        "required_columns": ("user_id", "full_name", "email", "role", "status", "created_at", "updated_at"),
        "key_columns": ("user_id",),
        "numeric_rules": {"user_id": {"integer": True, "min": 1}},
        "date_columns": ("created_at", "updated_at"),
        "email_columns": ("email",),
    },
    {
        "table_name": "sql_products",
        "sql": "SELECT product_id, product_name, category, description, price, stock_quantity, image_url, is_active, created_at, updated_at FROM products;",
        "required_columns": ("product_id", "product_name", "price", "stock_quantity", "is_active", "created_at", "updated_at"),
        "key_columns": ("product_id",),
        "numeric_rules": {
            "product_id": {"integer": True, "min": 1},
            "price": {"min": 0},
            "stock_quantity": {"integer": True, "min": 0},
        },
        "date_columns": ("created_at", "updated_at"),
    },
    {
        "table_name": "sql_cart_items",
        "sql": "SELECT cart_item_id, user_id, product_id, quantity, added_at FROM cart_items;",
        "required_columns": ("cart_item_id", "user_id", "product_id", "quantity", "added_at"),
        "key_columns": ("cart_item_id",),
        "numeric_rules": {
            "cart_item_id": {"integer": True, "min": 1},
            "user_id": {"integer": True, "min": 1},
            "product_id": {"integer": True, "min": 1},
            "quantity": {"integer": True, "min": 1},
        },
        "date_columns": ("added_at",),
    },
    {
        "table_name": "sql_cart_details",
        "sql": "SELECT cart_item_id, user_id, customer_name, customer_email, product_id, product_name, category, unit_price, quantity, total_item_price, added_at FROM vw_cart_details;",
        "required_columns": (
            "cart_item_id",
            "user_id",
            "customer_name",
            "customer_email",
            "product_id",
            "product_name",
            "unit_price",
            "quantity",
            "added_at",
        ),
        "key_columns": ("cart_item_id",),
        "numeric_rules": {
            "cart_item_id": {"integer": True, "min": 1},
            "user_id": {"integer": True, "min": 1},
            "product_id": {"integer": True, "min": 1},
            "unit_price": {"min": 0},
            "quantity": {"integer": True, "min": 1},
            "total_item_price": {"min": 0},
        },
        "date_columns": ("added_at",),
        "email_columns": ("customer_email",),
        "row_validations": {
            "item total does not match unit price and quantity": lambda frame: (
                frame["total_item_price"].isna()
                | (
                    frame["total_item_price"]
                    - frame["unit_price"] * frame["quantity"]
                ).abs().le(0.02)
            ),
        },
    }
]

def run_sqlserver_to_bigquery():
    print("=" * 65)
    print("   BẮT ĐẦU ĐỒNG BỘ: SQL SERVER (EcommerceDB) -> BIGQUERY")
    print(f"   Project: {PROJECT_ID} | Dataset: {DATASET_ID}")
    print("=" * 65)

    credentials = service_account.Credentials.from_service_account_file(KEY_PATH)
    client = bigquery.Client(credentials=credentials, project=PROJECT_ID)

    valid_user_ids = None
    valid_product_ids = None
    for item in TABLES:
        table_name = item["table_name"]
        sql_query = item["sql"]
        table_id = f"{PROJECT_ID}.{DATASET_ID}.{table_name}"

        print(f"\n[1/2] Đang đọc bảng [{table_name}] từ SQL Server...")
        source_df = query_dataframe(sql_query)
        foreign_keys = {}
        if table_name in ("sql_cart_items", "sql_cart_details"):
            if valid_user_ids is None or valid_product_ids is None:
                raise RuntimeError("Phải làm sạch users và products trước dữ liệu giỏ hàng.")
            foreign_keys = {
                "user_id": valid_user_ids,
                "product_id": valid_product_ids,
            }
        df = clean_dataframe(
            source_df,
            table_name=table_name,
            required_columns=item["required_columns"],
            key_columns=item["key_columns"],
            numeric_rules=item["numeric_rules"],
            date_columns=item["date_columns"],
            email_columns=item.get("email_columns", ()),
            foreign_keys=foreign_keys,
            row_validations=item.get("row_validations", {}),
        )

        if table_name == "sql_users":
            valid_user_ids = set(df["user_id"])
        elif table_name == "sql_products":
            valid_product_ids = set(df["product_id"])

        print(f"[2/2] Đang nạp lên BigQuery: {table_id}...")
        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            autodetect=True
        )
        job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
        job.result()
        print(f"      -> [THÀNH CÔNG] Bảng BigQuery [{table_name}] đã được đồng bộ!")

    print("\n" + "=" * 65)
    print("   TẤT CẢ CÁC BẢNG TỪ SQL SERVER ĐÃ ĐƯỢC NẠP LÊN BIGQUERY THÀNH CÔNG!")
    print("=" * 65)

if __name__ == "__main__":
    run_sqlserver_to_bigquery()

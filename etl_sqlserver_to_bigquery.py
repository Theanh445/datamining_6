"""
ETL Pipeline: Tự động trích xuất dữ liệu từ SQL Server (EcommerceDB) và nạp lên Google Cloud BigQuery
Cấu hình sẵn cho Project: dataminning-511306, Dataset: data_1
"""

import os
import sys
import pandas as pd
from datetime import datetime, timezone
from google.cloud import bigquery
from google.oauth2 import service_account
from sqlalchemy import create_engine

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
    return pd.read_sql_query(sql_query, con=engine)

# Cấu hình GCP
PROJECT_ID = "dataminning-511306"
DATASET_ID = "data_1"
KEY_PATH = "service_account.json"

TABLES = [
    {
        "table_name": "sql_users",
        "sql": "SELECT user_id, full_name, email, phone_number, address, role, status, created_at, updated_at FROM users;"
    },
    {
        "table_name": "sql_products",
        "sql": "SELECT product_id, product_name, category, description, price, stock_quantity, image_url, is_active, created_at, updated_at FROM products;"
    },
    {
        "table_name": "sql_cart_items",
        "sql": "SELECT cart_item_id, user_id, product_id, quantity, added_at FROM cart_items;"
    },
    {
        "table_name": "sql_cart_details",
        "sql": "SELECT cart_item_id, user_id, customer_name, customer_email, product_id, product_name, category, unit_price, quantity, total_item_price, added_at FROM vw_cart_details;"
    }
]

def run_sqlserver_to_bigquery():
    print("=" * 65)
    print("   BẮT ĐẦU ĐỒNG BỘ: SQL SERVER (EcommerceDB) -> BIGQUERY")
    print(f"   Project: {PROJECT_ID} | Dataset: {DATASET_ID}")
    print("=" * 65)

    credentials = service_account.Credentials.from_service_account_file(KEY_PATH)
    client = bigquery.Client(credentials=credentials, project=PROJECT_ID)

    for item in TABLES:
        table_name = item["table_name"]
        sql_query = item["sql"]
        table_id = f"{PROJECT_ID}.{DATASET_ID}.{table_name}"

        print(f"\n[1/2] Đang đọc bảng [{table_name}] từ SQL Server...")
        df = query_dataframe(sql_query)
        print(f"      -> Đã đọc {len(df)} dòng.")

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

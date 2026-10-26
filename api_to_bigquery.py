"""
Hướng dẫn nạp trực tiếp dữ liệu từ REST API lên Google Cloud BigQuery
Ví dụ thực tế sử dụng API sản phẩm thương mại điện tử từ: https://dummyjson.com/products
"""

import os
import sys
import requests
import pandas as pd
from datetime import datetime, timezone
from google.cloud import bigquery
from google.api_core.exceptions import NotFound
from google.oauth2 import service_account
from etl_data_cleaning import clean_dataframe

# Cấu hình UTF-8 cho console
if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8')
if hasattr(sys.stderr, 'reconfigure'):
    sys.stderr.reconfigure(encoding='utf-8')

# ==========================================================
# 1. CẤU HÌNH THÔNG TIN GOOGLE CLOUD
# ==========================================================
PROJECT_ID = os.getenv("GCP_PROJECT_ID", "dataminning-511306")
DATASET_ID = os.getenv("GCP_BIGQUERY_DATASET", "data_1")
KEY_PATH = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "service_account.json")

# URL API dữ liệu mẫu (hoặc thay bằng API thực tế của bạn)
API_URL = "https://dummyjson.com/products?limit=100"

def get_bigquery_client():
    """Khởi tạo kết nối BigQuery"""
    if os.path.exists(KEY_PATH):
        credentials = service_account.Credentials.from_service_account_file(KEY_PATH)
        return bigquery.Client(credentials=credentials, project=PROJECT_ID)
    return bigquery.Client(project=PROJECT_ID)

def ensure_dataset_exists(client):
    """Tự động kiểm tra và tạo Dataset nếu chưa có"""
    dataset_ref = bigquery.DatasetReference(PROJECT_ID, DATASET_ID)
    try:
        client.get_dataset(dataset_ref)
    except NotFound:
        print(f"-> Dataset '{DATASET_ID}' chưa tồn tại. Đang tự động tạo mới trên BigQuery...")
        dataset = bigquery.Dataset(dataset_ref)
        dataset.location = "US"  # Hoặc "asia-southeast1"
        client.create_dataset(dataset, exists_ok=True)
        print(f"-> [OK] Đã tạo thành công Dataset: {DATASET_ID}")

# ==========================================================
# 2. CÁCH 1: BATCH LOAD (DÙNG CHO DỮ LIỆU LỚN / CHẠY ĐỊNH KỲ)
# Khuyên dùng vì miễn phí quota streaming và tự động nhận diện kiểu dữ liệu
# ==========================================================
def fetch_api_and_load_batch(table_name="api_products_batch"):
    print(f"\n--- [CÁCH 1: BATCH LOAD] GỌI API: {API_URL} ---")
    
    # Bước 1: Gọi API lấy dữ liệu JSON
    response = requests.get(API_URL, timeout=15)
    response.raise_for_status()
    raw_data = response.json()
    
    products_list = raw_data.get("products", [])
    print(f"-> Đã tải về {len(products_list)} bản ghi từ API.")
    if not products_list:
        raise ValueError("API không trả về sản phẩm để nạp.")

    # Bước 2: Làm sạch và chuẩn hóa dữ liệu trước khi nạp
    df = pd.DataFrame(products_list)
    columns_to_keep = ['id', 'title', 'category', 'price', 'discountPercentage', 'rating', 'stock', 'brand']
    required_columns = ("id", "title", "price")
    missing_columns = sorted(set(required_columns).difference(df.columns))
    if missing_columns:
        raise ValueError(f"API thiếu các trường sản phẩm bắt buộc cho ETL: {missing_columns}")
    for column in set(columns_to_keep).difference(df.columns):
        df[column] = None
    df_clean = clean_dataframe(
        df[columns_to_keep],
        table_name="api_products_batch",
        required_columns=("id", "title", "price"),
        key_columns=("id",),
        numeric_rules={
            "id": {"integer": True, "min": 1},
            "price": {"min": 0},
            "discountPercentage": {"min": 0, "max": 100},
            "rating": {"min": 0, "max": 5},
            "stock": {"integer": True, "min": 0},
        },
    )
    df_clean['ingested_at'] = datetime.now(timezone.utc)

    # Bước 3: Nạp vào BigQuery
    client = get_bigquery_client()
    # Đảm bảo Dataset tồn tại
    ensure_dataset_exists(client)

    table_id = f"{PROJECT_ID}.{DATASET_ID}.{table_name}"
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE, # WRITE_TRUNCATE: ghi đè / WRITE_APPEND: nối thêm
        autodetect=True
    )

    print(f"-> Đang nạp {len(df_clean)} dòng lên BigQuery [{table_id}]...")
    job = client.load_table_from_dataframe(df_clean, table_id, job_config=job_config)
    job.result()
    print(f"-> [THÀNH CÔNG] Đã nạp dữ liệu lên BigQuery bảng: {table_id}")


# ==========================================================
# 3. CÁCH 2: STREAMING INSERT (DÙNG CHO REAL-TIME / WEBHOOK)
# Nạp từng dòng hoặc mảng JSON trực tiếp, dữ liệu có thể query ngay lập tức
# ==========================================================
def stream_api_data_directly(table_name="api_products_stream"):
    print(f"\n--- [CÁCH 2: STREAMING INSERT] TRỰC TIẾP JSON LÊN BIGQUERY ---")
    
    # Gọi API
    response = requests.get(API_URL, timeout=15)
    response.raise_for_status()
    products_list = response.json().get("products", [])[:10] # Lấy thử 10 dòng
    if not products_list:
        raise ValueError("API không trả về sản phẩm để stream.")

    stream_frame = pd.DataFrame(products_list)
    required_columns = ("id", "title", "category", "price", "rating")
    missing_columns = sorted({"id", "title", "price"}.difference(stream_frame.columns))
    if missing_columns:
        raise ValueError(f"API thiếu các trường sản phẩm cần stream: {missing_columns}")
    for column in set(required_columns).difference(stream_frame.columns):
        stream_frame[column] = None
    stream_frame = clean_dataframe(
        stream_frame[list(required_columns)],
        table_name="api_products_stream",
        required_columns=("id", "title", "price"),
        key_columns=("id",),
        numeric_rules={
            "id": {"integer": True, "min": 1},
            "price": {"min": 0},
            "rating": {"min": 0, "max": 5},
        },
    )

    # Chuẩn bị payload dạng dict có gắn thời gian
    now_str = datetime.now(timezone.utc).isoformat()
    rows_to_insert = stream_frame.astype(object).where(pd.notna(stream_frame), None).to_dict("records")
    for row in rows_to_insert:
        row["ingested_at"] = now_str

    client = get_bigquery_client()

    ensure_dataset_exists(client)

    table_id = f"{PROJECT_ID}.{DATASET_ID}.{table_name}"
    
    # Đối với Streaming, bảng cần tồn tại trước (nếu chưa có, tạo bảng với Schema cơ bản)
    try:
        client.get_table(table_id)
    except NotFound:
        schema = [
            bigquery.SchemaField("id", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("title", "STRING"),
            bigquery.SchemaField("category", "STRING"),
            bigquery.SchemaField("price", "FLOAT"),
            bigquery.SchemaField("rating", "FLOAT"),
            bigquery.SchemaField("ingested_at", "TIMESTAMP"),
        ]
        table = bigquery.Table(table_id, schema=schema)
        client.create_table(table)
        print(f"-> Đã tạo bảng đích: {table_id}")

    # Thực hiện Streaming nạp trực tiếp qua insert_rows_json
    try:
        errors = client.insert_rows_json(table_id, rows_to_insert)
        if not errors:
            print(f"-> [THÀNH CÔNG] Đã stream {len(rows_to_insert)} dòng vào {table_id} thành công!")
        else:
            print(f"[LỖI] Xảy ra lỗi khi streaming:", errors)
    except Exception as e:
        if "Streaming insert is not allowed in the free tier" in str(e):
            print("\n[LƯU Ý VỀ TÀI KHOẢN GCP]:")
            print("-> Tài khoản GCP của bạn hiện là Free Tier (chưa kích hoạt Billing).")
            print("-> BigQuery Free Tier CHỈ CHO PHÉP dùng [Cách 1: Batch Load] (hoàn toàn miễn phí).")
            print("-> Để dùng [Cách 2: Streaming Insert], cần kích hoạt tài khoản Billing (Credit Card) trên GCP.")
        else:
            print(f"[LỖI] Xảy ra lỗi: {e}")

if __name__ == "__main__":
    fetch_api_and_load_batch()
    stream_api_data_directly()

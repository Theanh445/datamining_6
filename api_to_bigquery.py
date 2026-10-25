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
from google.oauth2 import service_account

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
    else:
        try:
            return bigquery.Client(project=PROJECT_ID)
        except Exception:
            return None

def ensure_dataset_exists(client):
    """Tự động kiểm tra và tạo Dataset nếu chưa có"""
    dataset_ref = bigquery.DatasetReference(PROJECT_ID, DATASET_ID)
    try:
        client.get_dataset(dataset_ref)
    except Exception:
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

    # Bước 2: Tiền xử lý & làm phẳng (Flattening) dữ liệu bằng Pandas
    df = pd.DataFrame(products_list)
    
    # Chọn và chuẩn hóa các trường cần thiết
    columns_to_keep = ['id', 'title', 'category', 'price', 'discountPercentage', 'rating', 'stock', 'brand']
    available_cols = [c for c in columns_to_keep if c in df.columns]
    df_clean = df[available_cols].copy()
    
    # Bổ sung timestamp để biết thời điểm dữ liệu được nạp vào DWH
    df_clean['ingested_at'] = datetime.now(timezone.utc)

    # Bước 3: Nạp vào BigQuery
    client = get_bigquery_client()
    if not client:
        print("[LƯU Ý] Chưa cấu hình service_account.json.")
        return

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
    products_list = response.json().get("products", [])[:10] # Lấy thử 10 dòng
    
    # Chuẩn bị payload dạng dict có gắn thời gian
    now_str = datetime.now(timezone.utc).isoformat()
    rows_to_insert = []
    for item in products_list:
        rows_to_insert.append({
            "id": item.get("id"),
            "title": item.get("title"),
            "category": item.get("category"),
            "price": float(item.get("price", 0.0)),
            "rating": float(item.get("rating", 0.0)),
            "ingested_at": now_str
        })

    client = get_bigquery_client()
    if not client:
        print(f"[LƯU Ý] Chưa cấu hình service_account.json.")
        return

    ensure_dataset_exists(client)

    table_id = f"{PROJECT_ID}.{DATASET_ID}.{table_name}"
    
    # Đối với Streaming, bảng cần tồn tại trước (nếu chưa có, tạo bảng với Schema cơ bản)
    try:
        client.get_table(table_id)
    except Exception:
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

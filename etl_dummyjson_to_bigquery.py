"""
Quy trình ETL hoàn chỉnh: Lấy dữ liệu bán hàng (Carts, Products, Users) từ DummyJSON API và nạp lên Google Cloud BigQuery
Dự án: dataminning-511306 | Dataset: data_1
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

PROJECT_ID = "dataminning-511306"
DATASET_ID = "data_1"
KEY_PATH = "service_account.json"

BASE_URL = "https://dummyjson.com"

def get_bigquery_client():
    credentials = service_account.Credentials.from_service_account_file(KEY_PATH)
    return bigquery.Client(credentials=credentials, project=PROJECT_ID)

def load_df_to_bigquery(client, df: pd.DataFrame, table_name: str):
    """Nạp DataFrame lên bảng BigQuery đích"""
    table_id = f"{PROJECT_ID}.{DATASET_ID}.{table_name}"
    print(f"-> Đang nạp {len(df)} dòng vào BigQuery [{table_id}]...")
    
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        autodetect=True
    )
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()  # Đợi hoàn thành
    print(f"   [THÀNH CÔNG] Bảng {table_id} đã được nạp xong!\n")

def run_dummyjson_etl():
    print("=" * 65)
    print(" BẮT ĐẦU QUY TRÌNH ETL: DUMMYJSON API -> BIGQUERY")
    print("=" * 65)
    
    client = get_bigquery_client()
    now_utc = datetime.now(timezone.utc)

    # -------------------------------------------------------------
    # 1. LẤY VÀ XỬ LÝ DỮ LIỆU BÁN HÀNG / GIỎ HÀNG (CARTS API)
    # -------------------------------------------------------------
    print("\n[BƯỚC 1/3] Gọi API Giỏ hàng & Bán hàng (/carts)...")
    res_carts = requests.get(f"{BASE_URL}/carts?limit=0", timeout=30)
    res_carts.raise_for_status()
    carts_data = res_carts.json().get("carts", [])
    print(f"-> Đã lấy thành công {len(carts_data)} đơn hàng/giỏ hàng từ DummyJSON.")

    # 1.1. Bảng Đơn bán hàng (Orders / Carts Summary)
    orders_records = []
    # 1.2. Bảng Chi tiết từng sản phẩm trong đơn bán hàng (Order Items / Cart Items Flattened)
    order_items_records = []

    for cart in carts_data:
        c_id = cart.get("id")
        u_id = cart.get("userId")
        
        orders_records.append({
            "order_id": c_id,
            "user_id": u_id,
            "total_amount": float(cart.get("total", 0.0)),
            "discounted_amount": float(cart.get("discountedTotal", 0.0)),
            "total_products": int(cart.get("totalProducts", 0)),
            "total_quantity": int(cart.get("totalQuantity", 0)),
            "ingested_at": now_utc
        })

        for p in cart.get("products", []):
            order_items_records.append({
                "order_id": c_id,
                "user_id": u_id,
                "product_id": p.get("id"),
                "product_title": p.get("title"),
                "unit_price": float(p.get("price", 0.0)),
                "quantity": int(p.get("quantity", 1)),
                "total_price": float(p.get("total", 0.0)),
                "discount_percentage": float(p.get("discountPercentage", 0.0)),
                "discounted_price": float(p.get("discountedTotal", 0.0)),
                "thumbnail": p.get("thumbnail"),
                "ingested_at": now_utc
            })

    df_orders = pd.DataFrame(orders_records)
    df_order_items = pd.DataFrame(order_items_records)

    load_df_to_bigquery(client, df_orders, "dummyjson_sales_orders")
    load_df_to_bigquery(client, df_order_items, "dummyjson_sales_order_items")

    # -------------------------------------------------------------
    # 2. LẤY VÀ XỬ LÝ DANH MỤC SẢN PHẨM (PRODUCTS API)
    # -------------------------------------------------------------
    print("[BƯỚC 2/3] Gọi API Sản phẩm (/products)...")
    res_prod = requests.get(f"{BASE_URL}/products?limit=0", timeout=30)
    res_prod.raise_for_status()
    prod_data = res_prod.json().get("products", [])
    print(f"-> Đã lấy thành công {len(prod_data)} sản phẩm từ DummyJSON.")

    prod_records = []
    for p in prod_data:
        prod_records.append({
            "product_id": p.get("id"),
            "title": p.get("title"),
            "description": p.get("description"),
            "category": p.get("category"),
            "price": float(p.get("price", 0.0)),
            "discount_percentage": float(p.get("discountPercentage", 0.0)),
            "rating": float(p.get("rating", 0.0)),
            "stock": int(p.get("stock", 0)),
            "brand": p.get("brand"),
            "sku": p.get("sku"),
            "weight": p.get("weight"),
            "warranty_information": p.get("warrantyInformation"),
            "shipping_information": p.get("shippingInformation"),
            "availability_status": p.get("availabilityStatus"),
            "thumbnail": p.get("thumbnail"),
            "ingested_at": now_utc
        })
    df_products = pd.DataFrame(prod_records)
    load_df_to_bigquery(client, df_products, "dummyjson_products")

    # -------------------------------------------------------------
    # 3. LẤY VÀ XỬ LÝ DANH MỤC NGƯỜI DÙNG / KHÁCH HÀNG (USERS API)
    # -------------------------------------------------------------
    print("[BƯỚC 3/3] Gọi API Người dùng (/users)...")
    res_users = requests.get(f"{BASE_URL}/users?limit=0", timeout=30)
    res_users.raise_for_status()
    users_data = res_users.json().get("users", [])
    print(f"-> Đã lấy thành công {len(users_data)} người dùng từ DummyJSON.")

    user_records = []
    for u in users_data:
        addr = u.get("address", {})
        user_records.append({
            "user_id": u.get("id"),
            "first_name": u.get("firstName"),
            "last_name": u.get("lastName"),
            "maiden_name": u.get("maidenName"),
            "age": u.get("age"),
            "gender": u.get("gender"),
            "email": u.get("email"),
            "phone": u.get("phone"),
            "city": addr.get("city") if isinstance(addr, dict) else None,
            "state": addr.get("state") if isinstance(addr, dict) else None,
            "country": addr.get("country") if isinstance(addr, dict) else None,
            "company_name": u.get("company", {}).get("name") if isinstance(u.get("company"), dict) else None,
            "role": u.get("role"),
            "ingested_at": now_utc
        })
    df_users = pd.DataFrame(user_records)
    load_df_to_bigquery(client, df_users, "dummyjson_users")

    # -------------------------------------------------------------
    # TỔNG KẾT KẾT QUẢ NẠP
    # -------------------------------------------------------------
    print("=" * 65)
    print(" HOÀN TẤT NẠP DỮ LIỆU TỪ DUMMYJSON LÊN BIGQUERY THÀNH CÔNG!")
    print(f" - Bảng dummyjson_sales_orders     : {len(df_orders)} dòng (Đơn bán hàng)")
    print(f" - Bảng dummyjson_sales_order_items: {len(df_order_items)} dòng (Chi tiết từng món bán)")
    print(f" - Bảng dummyjson_products         : {len(df_products)} dòng (Danh mục sản phẩm)")
    print(f" - Bảng dummyjson_users            : {len(df_users)} dòng (Khách hàng)")
    print("=" * 65)

if __name__ == "__main__":
    run_dummyjson_etl()

"""
Quy trình ETL hoàn chỉnh: Lấy dữ liệu bán hàng (Carts, Products, Users) từ DummyJSON API và nạp lên Google Cloud BigQuery
Dự án: dataminning-511306 | Dataset: data_1
"""

import sys
import requests
import pandas as pd
from math import isclose
from datetime import datetime, timezone
from google.cloud import bigquery
from google.oauth2 import service_account
from etl_data_cleaning import clean_dataframe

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
    if df.empty:
        raise ValueError(f"Từ chối nạp bảng {table_name} vì không còn bản ghi hợp lệ.")
    table_id = f"{PROJECT_ID}.{DATASET_ID}.{table_name}"
    print(f"-> Đang nạp {len(df)} dòng vào BigQuery [{table_id}]...")
    
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        autodetect=True
    )
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()  # Đợi hoàn thành
    print(f"   [THÀNH CÔNG] Bảng {table_id} đã được nạp xong!\n")

def fetch_api_records(endpoint: str, key: str) -> list[dict]:
    response = requests.get(f"{BASE_URL}/{endpoint}?limit=0", timeout=30)
    response.raise_for_status()
    records = response.json().get(key)
    if not isinstance(records, list) or not records:
        raise ValueError(f"DummyJSON /{endpoint} không trả về bản ghi hợp lệ.")
    print(f"-> /{endpoint}: nhận {len(records)} bản ghi.")
    return records


def drop_inconsistent_orders(
    orders: pd.DataFrame, order_items: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    item_totals = order_items.groupby("order_id").agg(
        line_count=("line_number", "count"),
        total_quantity=("quantity", "sum"),
        total_amount=("total_price", "sum"),
        discounted_amount=("discounted_price", "sum"),
    )
    comparison = orders.merge(item_totals, on="order_id", how="left")
    consistent = (
        comparison["line_count"].notna()
        & comparison["line_count"].eq(comparison["total_products"])
        & comparison["total_quantity_y"].eq(comparison["total_quantity_x"])
        & comparison.apply(
            lambda row: isclose(
                row["total_amount_y"], row["total_amount_x"], abs_tol=0.02
            )
            and isclose(
                row["discounted_amount_y"],
                row["discounted_amount_x"],
                abs_tol=0.02,
            ),
            axis=1,
        )
    )
    invalid_order_ids = set(comparison.loc[~consistent, "order_id"])
    if invalid_order_ids:
        print(
            f"[CLEAN] Loại {len(invalid_order_ids)} đơn hàng và "
            f"{int(order_items['order_id'].isin(invalid_order_ids).sum())} dòng hàng "
            "do tổng đơn không khớp chi tiết."
        )
        orders = orders.loc[~orders["order_id"].isin(invalid_order_ids)].copy()
        order_items = order_items.loc[
            ~order_items["order_id"].isin(invalid_order_ids)
        ].copy()
    if orders.empty or order_items.empty:
        raise ValueError("Không còn đơn hàng hợp lệ sau khi đối soát tổng và chi tiết.")
    return orders, order_items


def run_dummyjson_etl():
    print("=" * 65)
    print(" BẮT ĐẦU QUY TRÌNH ETL: DUMMYJSON API -> BIGQUERY")
    print("=" * 65)

    carts_data = fetch_api_records("carts", "carts")
    products_data = fetch_api_records("products", "products")
    users_data = fetch_api_records("users", "users")

    product_records = [
        {
            "product_id": product.get("id"),
            "title": product.get("title"),
            "description": product.get("description"),
            "category": product.get("category"),
            "price": product.get("price"),
            "discount_percentage": product.get("discountPercentage"),
            "rating": product.get("rating"),
            "stock": product.get("stock"),
            "brand": product.get("brand"),
            "sku": product.get("sku"),
            "weight": product.get("weight"),
            "warranty_information": product.get("warrantyInformation"),
            "shipping_information": product.get("shippingInformation"),
            "availability_status": product.get("availabilityStatus"),
            "thumbnail": product.get("thumbnail"),
        }
        for product in products_data
    ]
    df_products = clean_dataframe(
        pd.DataFrame(product_records),
        table_name="dummyjson_products",
        required_columns=("product_id", "title", "price"),
        key_columns=("product_id",),
        numeric_rules={
            "product_id": {"integer": True, "min": 1},
            "price": {"min": 0},
            "discount_percentage": {"min": 0, "max": 100},
            "rating": {"min": 0, "max": 5},
            "stock": {"integer": True, "min": 0},
            "weight": {"min": 0},
        },
    )

    user_records = []
    for user in users_data:
        address = user.get("address")
        company = user.get("company")
        user_records.append(
            {
                "user_id": user.get("id"),
                "first_name": user.get("firstName"),
                "last_name": user.get("lastName"),
                "maiden_name": user.get("maidenName"),
                "age": user.get("age"),
                "gender": user.get("gender"),
                "email": user.get("email"),
                "phone": user.get("phone"),
                "city": address.get("city") if isinstance(address, dict) else None,
                "state": address.get("state") if isinstance(address, dict) else None,
                "country": address.get("country") if isinstance(address, dict) else None,
                "company_name": company.get("name") if isinstance(company, dict) else None,
                "role": user.get("role"),
            }
        )
    df_users = clean_dataframe(
        pd.DataFrame(user_records),
        table_name="dummyjson_users",
        required_columns=("user_id", "first_name", "last_name", "age", "email"),
        key_columns=("user_id",),
        numeric_rules={
            "user_id": {"integer": True, "min": 1},
            "age": {"integer": True, "min": 1, "max": 120},
        },
        email_columns=("email",),
    )
    valid_user_ids = set(df_users["user_id"])
    valid_product_ids = set(df_products["product_id"])

    orders_records = []
    order_items_records = []
    for cart in carts_data:
        order_id = cart.get("id")
        user_id = cart.get("userId")
        orders_records.append(
            {
                "order_id": order_id,
                "user_id": user_id,
                "total_amount": cart.get("total"),
                "discounted_amount": cart.get("discountedTotal"),
                "total_products": cart.get("totalProducts"),
                "total_quantity": cart.get("totalQuantity"),
            }
        )
        for line_number, product in enumerate(cart.get("products", []), start=1):
            order_items_records.append(
                {
                    "order_id": order_id,
                    "line_number": line_number,
                    "user_id": user_id,
                    "product_id": product.get("id"),
                    "product_title": product.get("title"),
                    "unit_price": product.get("price"),
                    "quantity": product.get("quantity"),
                    "total_price": product.get("total"),
                    "discount_percentage": product.get("discountPercentage"),
                    "discounted_price": product.get("discountedTotal"),
                    "thumbnail": product.get("thumbnail"),
                }
            )

    df_orders = clean_dataframe(
        pd.DataFrame(orders_records),
        table_name="dummyjson_sales_orders",
        required_columns=(
            "order_id",
            "user_id",
            "total_amount",
            "discounted_amount",
            "total_products",
            "total_quantity",
        ),
        key_columns=("order_id",),
        numeric_rules={
            "order_id": {"integer": True, "min": 1},
            "user_id": {"integer": True, "min": 1},
            "total_amount": {"min": 0},
            "discounted_amount": {"min": 0},
            "total_products": {"integer": True, "min": 0},
            "total_quantity": {"integer": True, "min": 0},
        },
        foreign_keys={"user_id": valid_user_ids},
        row_validations={
            "discount exceeds order total": lambda frame: frame["discounted_amount"]
            <= frame["total_amount"]
        },
    )
    valid_order_ids = set(df_orders["order_id"])
    df_order_items = clean_dataframe(
        pd.DataFrame(order_items_records),
        table_name="dummyjson_sales_order_items",
        required_columns=(
            "order_id",
            "line_number",
            "user_id",
            "product_id",
            "product_title",
            "unit_price",
            "quantity",
            "total_price",
            "discount_percentage",
            "discounted_price",
        ),
        key_columns=("order_id", "line_number"),
        numeric_rules={
            "order_id": {"integer": True, "min": 1},
            "line_number": {"integer": True, "min": 1},
            "user_id": {"integer": True, "min": 1},
            "product_id": {"integer": True, "min": 1},
            "unit_price": {"min": 0},
            "quantity": {"integer": True, "min": 1},
            "total_price": {"min": 0},
            "discount_percentage": {"min": 0, "max": 100},
            "discounted_price": {"min": 0},
        },
        foreign_keys={
            "order_id": valid_order_ids,
            "user_id": valid_user_ids,
            "product_id": valid_product_ids,
        },
        row_validations={
            "discount exceeds item total": lambda frame: frame["discounted_price"]
            <= frame["total_price"],
            "item total does not match price and quantity": lambda frame: (
                frame["total_price"] - frame["unit_price"] * frame["quantity"]
            ).abs()
            <= 0.02,
        },
    )
    df_orders, df_order_items = drop_inconsistent_orders(df_orders, df_order_items)
    df_order_items = df_order_items.drop(columns=["line_number"])

    now_utc = datetime.now(timezone.utc)
    for dataframe in (df_orders, df_order_items, df_products, df_users):
        dataframe["ingested_at"] = now_utc

    client = get_bigquery_client()
    load_df_to_bigquery(client, df_orders, "dummyjson_sales_orders")
    load_df_to_bigquery(client, df_order_items, "dummyjson_sales_order_items")
    load_df_to_bigquery(client, df_products, "dummyjson_products")
    load_df_to_bigquery(client, df_users, "dummyjson_users")

    print("=" * 65)
    print(" HOÀN TẤT NẠP DỮ LIỆU TỪ DUMMYJSON LÊN BIGQUERY!")
    print(f" - Bảng dummyjson_sales_orders     : {len(df_orders)} dòng")
    print(f" - Bảng dummyjson_sales_order_items: {len(df_order_items)} dòng")
    print(f" - Bảng dummyjson_products         : {len(df_products)} dòng")
    print(f" - Bảng dummyjson_users            : {len(df_users)} dòng")
    print("=" * 65)

if __name__ == "__main__":
    run_dummyjson_etl()

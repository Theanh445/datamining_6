"""
Kiểm tra kết nối và quyền hạn của Service Account tới BigQuery
"""

import sys
from google.cloud import bigquery
from google.oauth2 import service_account

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8')

PROJECT_ID = "dataminning-511306"
KEY_PATH = "service_account.json"

def test_connection():
    print("=== KIỂM TRA QUYỀN TRUY CẬP BIGQUERY ===")
    try:
        credentials = service_account.Credentials.from_service_account_file(KEY_PATH)
        client = bigquery.Client(credentials=credentials, project=PROJECT_ID)
        print(f"-> File key hợp lệ: {KEY_PATH}")
        print(f"-> Email Service Account: {credentials.service_account_email}")

        # Thử chạy query kiểm tra quyền bigquery.jobs.create
        query_job = client.query("SELECT 1 AS status")
        results = list(query_job.result())
        print("-> [THÀNH CÔNG] Quyền chạy Job/Query OK! Kết quả:", results[0].status)

        # Kiểm tra danh sách Dataset
        datasets = [d.dataset_id for d in client.list_datasets()]
        print(f"-> [THÀNH CÔNG] Quyền đọc Dataset OK! Các dataset hiện có: {datasets}")

        print("\n=> SERVICE ACCOUNT ĐÃ SẴN SÀNG ĐỂ NẠP DỮ LIỆU LÊN BIGQUERY!")

    except Exception as e:
        print(f"\n[LỖI PHÂN QUYỀN]: {e}")
        print("\nCÁCH KHẮC PHỤC TRÊN GOOGLE CLOUD CONSOLE:")
        print("1. Mở menu: IAM & Admin -> IAM")
        print(f"2. Tìm hoặc bấm 'Grant Access' cho email:")
        print(f"   {credentials.service_account_email if 'credentials' in locals() else 'bigquery-job-user@dataminning-511306.iam.gserviceaccount.com'}")
        print("3. Thêm vai trò (Role): 'BigQuery Admin' (hoặc 'BigQuery Data Editor' + 'BigQuery Job User')")
        print("4. Bấm Save và chạy lại kiểm tra.")

if __name__ == "__main__":
    test_connection()

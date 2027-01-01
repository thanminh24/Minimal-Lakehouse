import os
import requests

# Cấu hình
API_URL = "http://localhost:8000"
DATA_FOLDER = "/opt/lakehouse/project/data/GD"
SCHEMA_NAME = "app_db"

# Duyệt qua các file trong thư mục
for file_name in os.listdir(DATA_FOLDER):
    if file_name.endswith(".csv"):
        table_name = os.path.splitext(file_name)[0].lower()  # Tên bảng là tên file không có đuôi .csv

        print(f"Deleting table: {table_name}")

        response = requests.delete(
            f"{API_URL}/tables/{SCHEMA_NAME}/{table_name}"
        )

        if response.status_code == 200:
            print(f"✅ Deleted {table_name} → {response.json().get('message', '')}")
        else:
            print(f"❌ Failed to delete {table_name}: {response.status_code} - {response.text}")

import os
import requests

# Cấu hình
API_URL = "http://localhost:8000"
DATA_FOLDER = "/opt/lakehouse/project/data/GD"
SCHEMA_NAME = "app_db"

# Duyệt qua các file trong thư mục
for file_name in os.listdir(DATA_FOLDER):
    if file_name.endswith(".csv"):
        table_name = os.path.splitext(file_name)[0]  # Tên bảng là tên file không có đuôi .csv
        file_path = os.path.join(DATA_FOLDER, file_name)

        print(f"Uploading: {file_name} → Table: {table_name}")

        with open(file_path, "rb") as f:
            files = {"file": (file_name, f, "text/csv")}
            response = requests.post(
                f"{API_URL}/tables/{SCHEMA_NAME}/{table_name}",
                files=files
            )

        if response.status_code == 200:
            print(f"✅ Uploaded {file_name} → {response.json().get('message', '')}")
        else:
            print(f"❌ Failed to upload {file_name}: {response.status_code} - {response.text}")

import findspark
findspark.init()
from pyspark.sql import SparkSession
from fastapi import FastAPI, HTTPException, File, UploadFile
from pydantic import BaseModel
import uvicorn
import nest_asyncio
import logging
import os
import json
import uuid
from datetime import datetime
from fastapi.responses import HTMLResponse
import mimetypes

os.environ["HADOOP_CONF_DIR"] = "/opt/lakehouse/project/conf"

# Thiết lập logging
log_dir = "logs"
if not os.path.exists(log_dir):
    os.makedirs(log_dir)

log_file = os.path.join(log_dir, f"api_log_{datetime.now().strftime('%Y%m%d')}.log")
logging.basicConfig(
    filename=log_file,
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

# Khởi tạo SparkSession
spark = SparkSession.builder \
    .appName("Jupyter Iceberg S3 Test") \
    .config("spark.driver.host", "192.0.2.14") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.iceberg.type", "hive") \
    .config("spark.sql.catalog.iceberg.uri", "thrift://192.0.2.14:9083") \
    .config("spark.sql.catalog.iceberg.warehouse", "s3a://iceberg-bucket/warehouse") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://192.0.2.14:9000") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .config("iceberg.engine.hive.lock-enabled", "false") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
    .config("spark.jars.packages",
        "org.apache.iceberg:iceberg-spark-runtime-3.2_2.12:1.1.0," +
        "org.apache.hadoop:hadoop-aws:3.2.2," +
        "org.apache.hadoop:hadoop-common:3.2.2," +
        "org.postgresql:postgresql:42.2.23," +
        "com.amazonaws:aws-java-sdk-bundle:1.11.901," +
        "org.apache.hive:hive-exec:3.1.3," +
        "org.apache.hive:hive-metastore:3.1.3," +
        "com.google.guava:guava:27.0.1-jre") \
    .enableHiveSupport() \
    .getOrCreate()

# Khởi tạo FastAPI
app = FastAPI(title="Iceberg Management API")

# Định nghĩa schema cho dữ liệu (id, name)
class Record(BaseModel):
    id: int
    name: str

# File để lưu trữ danh sách catalog
catalog_file = "catalogs.json"

# Hàm để đọc danh sách catalog từ file
def load_catalogs_from_file():
    if os.path.exists(catalog_file):
        try:
            with open(catalog_file, "r") as f:
                content = f.read().strip()
                if content:
                    return json.loads(content)
                else:
                    logging.warning(f"Catalog file {catalog_file} is empty. Returning empty list.")
                    return []
        except (json.JSONDecodeError, ValueError) as e:
            logging.error(f"Error reading catalog file {catalog_file}: {str(e)}. Returning empty list.")
            return []
        except Exception as e:
            logging.error(f"Unexpected error reading catalog file {catalog_file}: {str(e)}. Returning empty list.")
            return []
    return []

# Hàm để lưu danh sách catalog vào file
def save_catalogs_to_file(catalogs):
    try:
        with open(catalog_file, "w") as f:
            json.dump(catalogs, f)
        logging.info(f"Successfully saved catalogs to {catalog_file}: {catalogs}")
    except Exception as e:
        logging.error(f"Error writing to catalog file {catalog_file}: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error writing to catalog file: {str(e)}")

# Lấy danh sách catalog tĩnh từ cấu hình Spark ban đầu
catalog_configs = spark.sparkContext.getConf().getAll()
catalog_list = set()
for key, value in catalog_configs:
    if key.startswith("spark.sql.catalog.") and not any(sub in key for sub in [".warehouse", ".uri", ".type"]):
        catalog_name = key.split("spark.sql.catalog.")[-1]
        catalog_list.add(catalog_name)

# Kết hợp với danh sách catalog từ file (nếu có)
catalog_list = sorted(list(set(catalog_list).union(set(load_catalogs_from_file()))))

# Khởi tạo lại các catalog từ file vào Spark (để đảm bảo Spark nhận diện các catalog đã lưu)
for catalog_name in catalog_list:
    if not any(key.startswith(f"spark.sql.catalog.{catalog_name}") for key, _ in catalog_configs):
        try:
            spark.conf.set(f"spark.sql.catalog.{catalog_name}", "org.apache.iceberg.spark.SparkCatalog")
            spark.conf.set(f"spark.sql.catalog.{catalog_name}.type", "hive")
            spark.conf.set(f"spark.sql.catalog.{catalog_name}.uri", "thrift://192.0.2.14:9083")
            logging.info(f"Initialized catalog {catalog_name} in Spark session.")
        except Exception as e:
            logging.error(f"Error initializing catalog {catalog_name} in Spark: {str(e)}")

def validate_schema_exists(schema_name: str):
    schemas = spark.sql("SHOW DATABASES").collect()
    existing_schemas = [row["namespace"] for row in schemas]
    if schema_name not in existing_schemas:
        raise HTTPException(status_code=404, detail=f"Schema iceberg.{schema_name} not found")

def validate_table_exists(schema_name: str, table_name: str):
    validate_schema_exists(schema_name)
    tables = spark.sql(f"SHOW TABLES IN iceberg.{schema_name}").collect()
    existing_tables = [row["name"] if "name" in row.asDict() else row["tableName"] for row in tables]
    if table_name not in existing_tables:
        raise HTTPException(status_code=404, detail=f"Table iceberg.{schema_name}.{table_name} not found")

@app.get("/", response_class=HTMLResponse)
async def upload_form():
    return """
    <!DOCTYPE html>
    <html>
    <head><title>Upload CSV to Iceberg</title></head>
    <body>
        <h2>Upload CSV File để tạo bảng Iceberg</h2>
        <form id="uploadForm" enctype="multipart/form-data">
            <label>Schema:</label><br>
            <input type="text" id="schema" name="schema" required><br><br>
            <label>Table:</label><br>
            <input type="text" id="table" name="table" required><br><br>
            <label>CSV File:</label><br>
            <input type="file" id="file" name="file" accept=".csv" required><br><br>
            <button type="submit">Upload</button>
        </form>
        <pre id="result"></pre>

        <script>
        document.getElementById('uploadForm').addEventListener('submit', async function(event) {
            event.preventDefault();
            const schema = document.getElementById('schema').value;
            const table = document.getElementById('table').value;
            const fileInput = document.getElementById('file');

            if (!schema || !table || fileInput.files.length === 0) {
                alert("Vui lòng nhập đủ thông tin và chọn file.");
                return;
            }

            const formData = new FormData();
            formData.append("file", fileInput.files[0]);

            const response = await fetch(`/tables/${schema}/${table}`, {
                method: "POST",
                body: formData
            });

            const result = await response.json();
            document.getElementById('result').textContent = JSON.stringify(result, null, 2);
        });
        </script>
    </body>
    </html>
    """

# # 1. API quản lý catalog
# TRINO_CATALOG_DIR = "/opt/lakehouse/project/conf/trino/catalog/"

# # Lấy danh sách catalog
# app.get("/catalogs")
# async def list_trino_catalogs():
#     try:
#         catalogs = [f[:-11] for f in os.listdir(TRINO_CATALOG_DIR) if f.endswith(".properties")]
#         return {"catalogs": catalogs}
#     except Exception as e:
#         raise HTTPException(status_code=500, detail=f"Failed to list catalogs: {str(e)}")

# @app.get("/catalogs/{catalog_name}")
# async def get_trino_catalog_config(catalog_name: str):
#     try:
#         file_path = os.path.join(TRINO_CATALOG_DIR, f"{catalog_name}.properties")
#         if not os.path.exists(file_path):
#             raise HTTPException(status_code=404, detail="Catalog not found")

#         with open(file_path, "r") as f:
#             lines = f.readlines()
#             config = dict(line.strip().split("=", 1) for line in lines if "=" in line)

#         return {"catalog": catalog_name, "config": config}
#     except Exception as e:
#         raise HTTPException(status_code=500, detail=f"Failed to read catalog config: {str(e)}")

# @app.post("/catalogs/{catalog_name}")
# async def create_trino_catalog(catalog_name: str, config: dict):
#     try:
#         file_path = os.path.join(TRINO_CATALOG_DIR, f"{catalog_name}.properties")
#         if os.path.exists(file_path):
#             raise HTTPException(status_code=400, detail="Catalog already exists")

#         with open(file_path, "w") as f:
#             for k, v in config.items():
#                 f.write(f"{k}={v}\n")

#         return {"message": f"Catalog {catalog_name} created for Trino."}
#     except Exception as e:
#         raise HTTPException(status_code=500, detail=f"Failed to create catalog: {str(e)}")

# @app.put("/catalogs/{catalog_name}")
# async def update_trino_catalog(catalog_name: str, config: dict):
#     try:
#         file_path = os.path.join(TRINO_CATALOG_DIR, f"{catalog_name}.properties")
#         if not os.path.exists(file_path):
#             raise HTTPException(status_code=404, detail="Catalog not found")

#         with open(file_path, "w") as f:
#             for k, v in config.items():
#                 f.write(f"{k}={v}\n")

#         return {"message": f"Catalog {catalog_name} updated."}
#     except Exception as e:
#         raise HTTPException(status_code=500, detail=f"Failed to update catalog: {str(e)}")

# @app.delete("/catalogs/{catalog_name}")
# async def delete_trino_catalog(catalog_name: str):
#     try:
#         file_path = os.path.join(TRINO_CATALOG_DIR, f"{catalog_name}.properties")
#         if not os.path.exists(file_path):
#             raise HTTPException(status_code=404, detail="Catalog not found")

#         os.remove(file_path)
#         return {"message": f"Catalog {catalog_name} deleted."}
#     except Exception as e:
#         raise HTTPException(status_code=500, detail=f"Failed to delete catalog: {str(e)}")

# 2. API quản lý schema (database)

# Lấy các schema của catalog
@app.get("/schemas")
async def list_schemas():
    try:
        schemas = spark.sql("SHOW DATABASES").collect()
        result = [row["namespace"] for row in schemas]
        logging.info(f"List schemas: {result}")
        return {"schemas": result}
    except Exception as e:
        logging.error(f"Error listing schemas: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error listing schemas: {str(e)}")

# Tạo schema
@app.post("/schemas/{schema_name}")
async def create_schema(schema_name: str):
    try:
        schemas = [row["namespace"] for row in spark.sql("SHOW DATABASES").collect()]
        if schema_name in schemas:
            raise HTTPException(status_code=400, detail=f"Schema iceberg.{schema_name} already exists")
        spark.sql(f"CREATE DATABASE iceberg.{schema_name}")
        logging.info(f"Created schema: iceberg.{schema_name}")
        return {"message": f"Schema iceberg.{schema_name} created successfully"}
    except Exception as e:
        logging.error(f"Error creating schema: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error creating schema: {str(e)}")

# Xóa schema
@app.delete("/schemas/{schema_name}")
async def delete_schema(schema_name: str):
    try:
        validate_schema_exists(schema_name)
        spark.sql(f"DROP DATABASE iceberg.{schema_name} CASCADE")
        logging.info(f"Deleted schema: iceberg.{schema_name}")
        return {"message": f"Schema iceberg.{schema_name} deleted successfully"}
    except Exception as e:
        logging.error(f"Error deleting schema: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error deleting schema: {str(e)}")

# 3. API quản lý table

# ( Khai báo tên schema để lấy các bảng có trong schema)
@app.get("/tables/{schema_name}")
async def list_tables(schema_name: str):
    try:
        validate_schema_exists(schema_name)
        tables = spark.sql(f"SHOW TABLES IN iceberg.{schema_name}").collect()
        if tables and "name" in tables[0].asDict():
            result = [row["name"] for row in tables]
        elif tables and "tableName" in tables[0].asDict():
            result = [row["tableName"] for row in tables]
        else:
            result = [row[1] for row in tables]
        logging.info(f"Tables in {schema_name}: {result}")
        return {"tables": result}
    except Exception as e:
        logging.error(f"Error listing tables: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error listing tables: {str(e)}")

# ( Khai báo tên schema và tên bảng)
@app.post("/tables/{schema_name}/{table_name}")
async def create_table_from_upload(schema_name: str, table_name: str, file: UploadFile = File(...)):
    try:
        # 1. Ghi file tạm
        file_suffix = os.path.splitext(file.filename)[-1].lower()
        temp_path = f"/tmp/{uuid.uuid4()}_{file.filename}"
        with open(temp_path, "wb") as f:
            f.write(await file.read())

        # 2. Xác định định dạng file
        format_map = {
            ".csv": "csv",
            ".parquet": "parquet",
            ".orc": "orc",
            ".json": "json",
            ".avro": "avro"
        }

        detected_format = format_map.get(file_suffix)
        if not detected_format:
            raise HTTPException(status_code=400, detail=f"Unsupported file format: {file_suffix}")

        # 3. Đọc file bằng Spark theo định dạng
        if detected_format == "csv":
            df = spark.read.option("header", "true").option("inferSchema", "true").option("encoding", "utf-8").csv(f"file://{temp_path}")
        elif detected_format == "json":
            df = spark.read.option("multiLine", "true").json(f"file://{temp_path}")
        else:
            df = getattr(spark.read, detected_format)(f"file://{temp_path}")

        # 4. Tạo schema nếu chưa có
        spark.sql(f"CREATE DATABASE IF NOT EXISTS iceberg.{schema_name}")

        # 5. Ghi bảng Iceberg
        full_table_name = f"iceberg.{schema_name}.{table_name}"
        df.writeTo(full_table_name).createOrReplace()

        # 6. Lấy thông tin schema và mẫu dữ liệu
        schema_info = [{"name": f.name, "type": f.dataType.simpleString()} for f in df.schema.fields]
        sample_data = df.limit(15).collect()
        sample_rows = [{field.name: str(row[field.name]) for field in df.schema.fields} for row in sample_data]

        # 7. Xóa file tạm
        if os.path.exists(temp_path):
            os.remove(temp_path)

        logging.info(f"Created table {full_table_name} from uploaded file {file.filename}")
        return {
            "message": f"Table {full_table_name} created successfully",
            "file_name": file.filename,
            "format": detected_format,
            "columns": schema_info,
            "sample": sample_rows
        }

    except Exception as e:
        logging.error(f"Error creating table from file: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error creating table: {str(e)}")

# Xóa bảng (khai báo tên schema và tên bảng)
@app.delete("/tables/{schema_name}/{table_name}")
async def delete_table(schema_name: str, table_name: str):
    try:
        validate_table_exists(schema_name, table_name)
        full = f"iceberg.{schema_name}.{table_name}"
        spark.sql(f"DROP TABLE {full}")
        logging.info(f"Deleted table: {full}")
        return {"message": f"Table {full} deleted successfully"}
    except Exception as e:
        logging.error(f"Error deleting table: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error deleting table: {str(e)}")

# 4. API để xem log
@app.get("/logs")
async def get_logs():
    try:
        if not os.path.exists(log_file):
            logging.warning("Log file not found.")
            raise HTTPException(status_code=404, detail="Log file not found")
        with open(log_file, "r") as f:
            logs = f.readlines()
        logging.info("Fetched logs successfully")
        return {"logs": logs}
    except Exception as e:
        logging.error(f"Error reading logs: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error reading logs: {str(e)}")

# 5. Tạo materialized-view
@app.get("/tables/{schema_name}/view/{view_name}")
async def get_materialized_view(schema_name: str, view_name: str):
    try:
        full_view = f"iceberg.{schema_name}.{view_name}"
        df = spark.sql(f"SELECT * FROM {full_view} LIMIT 15")
        records = [row.asDict() for row in df.collect()]
        return {
            "view": full_view,
            "sample": records
        }
    except Exception as e:
        logging.error(f"Error fetching materialized view {view_name}: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error fetching materialized view: {str(e)}")

@app.post("/tables/{schema_name}/{source_table}/materialized-view")
async def create_materialized_view(schema_name: str, source_table: str, payload: dict):
    try:
        view_name = payload.get("view_name")
        if not view_name:
            raise HTTPException(status_code=400, detail="view_name is required")

        schemas = [row["namespace"] for row in spark.sql("SHOW DATABASES").collect()]
        if schema_name not in schemas:
            raise HTTPException(status_code=404, detail=f"Schema iceberg.{schema_name} not found")

        tables = spark.sql(f"SHOW TABLES IN iceberg.{schema_name}").collect()
        table_names = [row["name"] if "name" in row.asDict() else row["tableName"] for row in tables]
        if source_table not in table_names:
            raise HTTPException(status_code=404, detail=f"Source table iceberg.{schema_name}.{source_table} not found")

        full_view = f"iceberg.{schema_name}.{view_name}"
        full_source = f"iceberg.{schema_name}.{source_table}"

        df = spark.sql(f"SELECT * FROM {full_source}")
        df.writeTo(full_view).createOrReplace()

        return {
            "message": "Materialized view (as physical table) created successfully",
            "output": f"/tables/{schema_name}/view/{view_name}",
            "source": full_source
        }

    except Exception as e:
        logging.error(f"Error creating materialized view: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error creating materialized view: {str(e)}")

# Chạy server
if __name__ == "__main__":
    nest_asyncio.apply()
    uvicorn.run(app, host="0.0.0.0", port=8000)

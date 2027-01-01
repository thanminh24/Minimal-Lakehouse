# import requests
# import json
# import os
# import time
# from pyspark.sql import SparkSession
# from pyspark.sql.functions import from_json, col
# from pyspark.sql.types import StructType, StringType, IntegerType
# from pyspark.sql.utils import AnalysisException

# # ---------- 1. Gửi connector test.json đến Kafka Connect ----------
# CONNECTOR_NAME = "sqlserver"
# CONNECT_URL = "http://localhost:8083/connectors"

# def register_connector():
#     connector_config = {
#         "name": CONNECTOR_NAME,
#         "config": {
#                 "connector.class": "io.debezium.connector.sqlserver.SqlServerConnector",
#                 "database.hostname": "sqlserver",
#                 "database.port": "1433",
#                 "database.user": "sa",
#                 "database.password": "change-me-password",
#                 "database.names": "app_db",
#                 "topic.prefix": "app_db",
#                 "table.include.list": "dbo.customers",
#                 "snapshot.mode": "initial",
#                 "tasks.max": "1",
#                 "transforms": "route",
#                 "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
#                 "transforms.route.regex": "app_db\\.app_db\\.(.*)",
#                 "transforms.route.replacement": "app_db.$1",
#                 "database.encrypt": "false",
#                 "database.trustServerCertificate": "true",
#                 "schema.history.internal.kafka.bootstrap.servers": "kafka:29092",
#                 "schema.history.internal.kafka.topic": "schema.app_db"
#             }
#         }
#     headers = {"Content-Type": "application/json"}
#     exists = requests.get(f"{CONNECT_URL}/{CONNECTOR_NAME}")
#     if exists.status_code != 200:
#         print(f"→ Đăng ký connector mới: {CONNECTOR_NAME}")
#         res = requests.post(CONNECT_URL, headers=headers, data=json.dumps(connector_config))
#         print(res.status_code, res.text)
#     else:
#         print(f"✓ Connector {CONNECTOR_NAME} đã tồn tại.")

# register_connector()
# time.sleep(5)

# # ---------- 2. Khởi tạo SparkSession ----------
# os.environ["HADOOP_CONF_DIR"] = os.getenv("HADOOP_CONF_DIR", "/opt/lakehouse/project/conf")
# S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
# S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin123")
# S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://192.0.2.14:9000")

# # Khởi tạo SparkSession
# spark = SparkSession.builder \
#     .appName("Jupyter Iceberg S3 Test") \
#     .config("spark.driver.host", "192.0.2.14") \
#     .config("spark.driver.bindAddress", "0.0.0.0") \
#     .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
#     .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
#     .config("spark.sql.catalog.iceberg.type", "hive") \
#     .config("spark.sql.catalog.iceberg.uri", "thrift://192.0.2.14:9083") \
#     .config("spark.sql.catalog.iceberg.warehouse", "s3a://iceberg-bucket/warehouse") \
#     .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY) \
#     .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY) \
#     .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT) \
#     .config("spark.hadoop.fs.s3a.path.style.access", "true") \
#     .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
#     .config("iceberg.engine.hive.lock-enabled", "false") \
#     .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
#     .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
#     .config("spark.jars.packages",
#         "org.apache.iceberg:iceberg-spark-runtime-3.2_2.12:1.1.0,"
#         "org.apache.hadoop:hadoop-aws:3.2.2,"
#         "org.apache.hadoop:hadoop-common:3.2.2,"
#         "org.postgresql:postgresql:42.2.23,"
#         "org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.0,"
#         "com.amazonaws:aws-java-sdk-bundle:1.11.901,"
#         "org.apache.hive:hive-exec:3.1.3,"
#         "org.apache.hive:hive-metastore:3.1.3,"
#         "com.google.guava:guava:27.0.1-jre") \
#     .enableHiveSupport() \
#     .getOrCreate()

# # ---------- 3. Kiểm tra bảng Iceberg ----------
# table = "iceberg.app_db.customers"

# try:
#     spark.sql(f"DESCRIBE TABLE {table}")
#     print(f"✅ Table {table} already exists")
# except AnalysisException:
#     print(f"🆕 Creating Iceberg table: {table}")
#     spark.sql(f"""
#         CREATE TABLE {table} (
#             id INT,
#             name STRING,
#             email STRING
#         )
#         USING ICEBERG
#     """)

# # ---------- 4. Đọc dữ liệu từ Kafka ----------
# schema = StructType() \
#     .add("after", StructType() \
#         .add("id", IntegerType()) \
#         .add("name", StringType()) \
#         .add("email", StringType()))

# df_kafka = spark.readStream \
#     .format("kafka") \
#     .option("kafka.bootstrap.servers", "192.0.2.14:9092") \
#     .option("subscribe", "app_db.dbo.customers") \
#     .option("startingOffsets", "earliest") \
#     .load()

# print("🧠 Kafka Bootstrap Server:", "192.0.2.14:9092")

# df_parsed = df_kafka.selectExpr("CAST(value AS STRING)") \
#     .select(from_json(col("value"), schema).alias("data")) \
#     .select("data.after.*")

# # ---------- 5. Ghi vào Iceberg ----------
# query = df_parsed.writeStream \
#     .format("iceberg") \
#     .outputMode("append") \
#     .option("checkpointLocation", "s3a://iceberg-bucket/checkpoints/customers") \
#     .toTable(table)

# query.awaitTermination()

import requests
import json
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType
from pyspark.sql.utils import AnalysisException

# ---------- 1. Gửi connector test.json đến Kafka Connect ----------
CONNECTOR_NAME = "sqlserver"
CONNECT_URL = "http://localhost:8083/connectors"

def register_connector():
    connector_config = {
        "name": CONNECTOR_NAME,
        "config": {
            "connector.class": "io.debezium.connector.sqlserver.SqlServerConnector",
            "database.hostname": "sqlserver",
            "database.port": "1433",
            "database.user": "sa",
            "database.password": "change-me-password",
            "database.names": "app_db",
            "topic.prefix": "app_db",
            "table.include.list": "dbo.customers",
            "snapshot.mode": "initial",
            "tasks.max": "1",
            "transforms": "route",
            "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
            "transforms.route.regex": "app_db\\.app_db\\.(.*)",
            "transforms.route.replacement": "app_db.$1",
            "database.encrypt": "false",
            "database.trustServerCertificate": "true",
            "schema.history.internal.kafka.bootstrap.servers": "kafka:29092",
            "schema.history.internal.kafka.topic": "schema.app_db"
        }
    }
    headers = {"Content-Type": "application/json"}
    exists = requests.get(f"{CONNECT_URL}/{CONNECTOR_NAME}")
    if exists.status_code != 200:
        print(f"→ Đăng ký connector mới: {CONNECTOR_NAME}")
        res = requests.post(CONNECT_URL, headers=headers, data=json.dumps(connector_config))
        print(res.status_code, res.text)
    else:
        print(f"✓ Connector {CONNECTOR_NAME} đã tồn tại.")

register_connector()
time.sleep(5)

# ---------- 2. Khởi tạo SparkSession ----------
os.environ["HADOOP_CONF_DIR"] = os.getenv("HADOOP_CONF_DIR", "/opt/lakehouse/project/conf")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin123")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://192.0.2.14:9000")

spark = SparkSession.builder \
    .appName("Jupyter Iceberg S3 Test") \
    .config("spark.driver.host", "192.0.2.14") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.iceberg.type", "hive") \
    .config("spark.sql.catalog.iceberg.uri", "thrift://192.0.2.14:9083") \
    .config("spark.sql.catalog.iceberg.warehouse", "s3a://iceberg-bucket/warehouse") \
    .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .config("iceberg.engine.hive.lock-enabled", "false") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
    .config("spark.jars.packages",
        "org.apache.iceberg:iceberg-spark-runtime-3.2_2.12:1.1.0,"
        "org.apache.hadoop:hadoop-aws:3.2.2,"
        "org.apache.hadoop:hadoop-common:3.2.2,"
        "org.postgresql:postgresql:42.2.23,"
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.0,"
        "com.amazonaws:aws-java-sdk-bundle:1.11.901,"
        "org.apache.hive:hive-exec:3.1.3,"
        "org.apache.hive:hive-metastore:3.1.3,"
        "com.google.guava:guava:27.0.1-jre") \
    .enableHiveSupport() \
    .getOrCreate()

# ---------- 3. Kiểm tra bảng Iceberg ----------
table = "iceberg.app_db.customers"
try:
    spark.sql(f"DESCRIBE TABLE {table}")
    print(f"✅ Table {table} already exists")
except AnalysisException:
    print(f"🆕 Creating Iceberg table: {table}")
    spark.sql(f"""
        CREATE TABLE {table} (
            id INT,
            name STRING,
            email STRING
        )
        USING ICEBERG
    """)

# ---------- 4. Đọc dữ liệu từ Kafka ----------
schema = StructType().add("payload", StructType().add("after", StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("email", StringType(), True),
])))

df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "192.0.2.14:9092") \
    .option("subscribe", "app_db.dbo.customers") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

print("🧠 Kafka Bootstrap Server:", "192.0.2.14:9092")

df_parsed = df_kafka.selectExpr("CAST(value AS STRING) AS json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select("data.payload.after.*")

# ---------- 5. Ghi vào Iceberg ----------
query = df_parsed.writeStream \
    .format("iceberg") \
    .outputMode("append") \
    .option("checkpointLocation", "s3a://iceberg-bucket/checkpoints/customers") \
    .toTable("iceberg.app_db.customers")

query.awaitTermination()
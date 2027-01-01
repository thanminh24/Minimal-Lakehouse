import requests
import json
import os
import time
import pyodbc
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, lit, when
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, TimestampType
from pyspark.sql.utils import AnalysisException

# ----------- 1. Tự động bật CDC cho các bảng hợp lệ -----------
def list_enableable_tables():
    conn_str = (
        "DRIVER={ODBC Driver 17 for SQL Server};"
        "SERVER=192.0.2.14,1433;"
        "DATABASE=app_db;"
        "UID=sa;"
        "PWD=change-me-password"
    )
    conn = pyodbc.connect(conn_str)
    cursor = conn.cursor()

    cursor.execute("""
        SELECT s.name AS schema_name, t.name AS table_name
        FROM sys.tables t
        JOIN sys.schemas s ON t.schema_id = s.schema_id
        WHERE t.is_ms_shipped = 0 AND s.name NOT IN ('cdc', 'sys')
              AND t.name NOT LIKE 'sys%' AND t.name NOT LIKE 'queue_%'
    """)
    tables = cursor.fetchall()

    enabled = []
    for schema, table in tables:
        full_table = f"{schema}.{table}"
        try:
            print(f"🔁 Enabling CDC for: {full_table}")
            cursor.execute(f"""
                EXEC sys.sp_cdc_enable_table
                    @source_schema = N'{schema}',
                    @source_name = N'{table}',
                    @role_name = NULL;
            """)
            conn.commit()
            enabled.append(full_table)
        except Exception as e:
            print(f"❌ Failed to enable CDC for {full_table}: {e}")

    cursor.execute("SELECT capture_instance FROM cdc.change_tables")
    cdc_enabled = [row[0] for row in cursor.fetchall()]
    print("📋 CDC enabled tables:", cdc_enabled)

    conn.close()
    return cdc_enabled

# ----------- Hàm mới để lấy thông tin kiểu dữ liệu từ SQL Server -----------
def get_table_column_types():
    conn_str = (
        "DRIVER={ODBC Driver 17 for SQL Server};"
        "SERVER=192.0.2.14,1433;"
        "DATABASE=app_db;"
        "UID=sa;"
        "PWD=change-me-password"
    )
    conn = pyodbc.connect(conn_str)
    cursor = conn.cursor()
    
    # Lấy thông tin kiểu dữ liệu của tất cả các cột trong cơ sở dữ liệu
    cursor.execute("""
        SELECT 
            TABLE_SCHEMA,
            TABLE_NAME,
            COLUMN_NAME,
            DATA_TYPE
        FROM 
            INFORMATION_SCHEMA.COLUMNS
        WHERE 
            TABLE_SCHEMA NOT IN ('cdc', 'sys')
    """)
    
    column_types = {}
    for schema, table, column, data_type in cursor.fetchall():
        table_key = f"{schema}.{table}"
        if table_key not in column_types:
            column_types[table_key] = {}
        
        column_types[table_key][column] = data_type
    
    conn.close()
    print(f"📊 Loaded metadata for {len(column_types)} tables")
    return column_types

cdc_instances = list_enableable_tables()
tables_list = ["dbo." + t.split("_", 1)[1] for t in cdc_instances]
table_include_list = ",".join(tables_list)

# Lấy thông tin kiểu dữ liệu của các cột
TABLE_COLUMN_TYPES = get_table_column_types()

# ----------- 2. Gửi connector Debezium đến Kafka Connect -----------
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
            "table.include.list": table_include_list,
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

# ----------- 3. SparkSession -----------
os.environ["HADOOP_CONF_DIR"] = os.getenv("HADOOP_CONF_DIR", "/opt/lakehouse/project/conf")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin123")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://192.0.2.14:9000")

spark = SparkSession.builder \
    .appName("CDC_MultiTable_To_Iceberg") \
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
        "org.apache.iceberg:iceberg-spark-runtime-3.2_2.12:1.1.0," +
        "org.apache.hadoop:hadoop-aws:3.2.2," +
        "org.apache.hadoop:hadoop-common:3.2.2," +
        "org.postgresql:postgresql:42.2.23," +
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.0," +
        "com.amazonaws:aws-java-sdk-bundle:1.11.901," +
        "org.apache.hive:hive-exec:3.1.3," +
        "org.apache.hive:hive-metastore:3.1.3," +
        "com.google.guava:guava:27.0.1-jre") \
    .enableHiveSupport() \
    .getOrCreate()

# ----------- 4. Đọc từ Kafka -----------
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "192.0.2.14:9092") \
    .option("subscribePattern", "app_db\\.dbo\\..*") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

# ----------- 5. Xử lý CDC stream và ghi vào Iceberg -----------
# Hàm chuyển đổi kiểu SQL Server sang kiểu Spark
def sql_to_spark_type(sql_type):
    # Ánh xạ các kiểu dữ liệu SQL Server sang Spark
    type_mapping = {
        # Kiểu số nguyên
        'int': IntegerType(),
        'bigint': IntegerType(),
        'smallint': IntegerType(),
        'tinyint': IntegerType(),
        # Kiểu số thực
        'decimal': FloatType(),
        'numeric': FloatType(),
        'float': FloatType(),
        'real': FloatType(),
        # Kiểu ngày giờ
        'date': TimestampType(),
        'datetime': TimestampType(),
        'datetime2': TimestampType(),
        'smalldatetime': TimestampType(),
        # Mặc định là chuỗi
        'char': StringType(),
        'varchar': StringType(),
        'nvarchar': StringType(),
        'nchar': StringType(),
        'text': StringType(),
        'ntext': StringType(),
    }
    
    # Trả về kiểu tương ứng hoặc StringType nếu không tìm thấy
    return type_mapping.get(sql_type.lower(), StringType())

def process_cdc_events(df, epoch_id):
    # Kiểm tra xem batch có dữ liệu không
    if not df.take(1):
        return
    
    # Parse JSON từ Kafka
    df_parsed = df.selectExpr("topic", "CAST(value AS STRING) AS json_str")
    
    # Nhóm dữ liệu theo topic
    topics = df_parsed.select("topic").distinct().collect()
    
    for row in topics:
        topic = row["topic"]
        table_name = topic.split(".")[-1]  # app_db.dbo.table_name -> table_name
        full_table_name = f"dbo.{table_name}"  # Khóa để tra cứu trong TABLE_COLUMN_TYPES
        iceberg_table = f"iceberg.app_db.{table_name}"
        
        # Lọc dữ liệu cho topic này
        df_table = df_parsed.filter(f"topic = '{topic}'")
        
        # Parse trường payload.after từ JSON
        df_data = df_table.select(from_json(col("json_str"), "STRUCT<payload: STRUCT<after: STRING>>").alias("data")) \
            .select("data.payload.after").alias("after")
        
        # Lấy một bản ghi mẫu để suy ra schema
        sample_row = df_data.select("after").filter(col("after").isNotNull()).take(1)
        if not sample_row:
            print(f"⚠️ No valid data for table {table_name}")
            continue
        
        # Parse JSON từ after để suy ra schema
        sample_json = sample_row[0]["after"]
        import json as pyjson
        try:
            sample_data = pyjson.loads(sample_json)
            # Suy ra schema động: tất cả cột là STRING
            schema_fields = [StructField(key, StringType(), True) for key in sample_data.keys()]
            after_schema = StructType(schema_fields)
        except Exception as e:
            print(f"❌ Failed to parse JSON for table {table_name}: {str(e)}")
            continue
        
        # Parse after thành struct với schema động
        df_data = df_data.select(from_json(col("after"), after_schema).alias("after_struct"))
        
        # Chuyển struct thành các cột
        after_cols = df_data.select("after_struct.*")
        if not after_cols.take(1):
            print(f"⚠️ No data for table {table_name}")
            continue
        
        # Debug: In dữ liệu CDC để kiểm tra
        print(f"📋 CDC data for table {table_name}:")
        after_cols.show(5, truncate=False)
        
        # Đếm số lượng bản ghi
        record_count = after_cols.count()
        print(f"📊 Processing {record_count} changes for table {table_name}")
        
        # Kiểm tra xem bảng Iceberg đã tồn tại chưa
        try:
            spark.sql(f"SELECT 1 FROM {iceberg_table} LIMIT 1")
            print(f"✅ Table {iceberg_table} exists")
        except AnalysisException:
            print(f"🆕 Creating Iceberg table: {iceberg_table}")
            
            # Tạo bảng với schema từ dữ liệu CDC và kiểu dữ liệu từ metadata
            columns = []
            for column_name in after_cols.columns:
                # Xác định kiểu dữ liệu từ metadata của SQL Server
                if full_table_name in TABLE_COLUMN_TYPES and column_name in TABLE_COLUMN_TYPES[full_table_name]:
                    sql_type = TABLE_COLUMN_TYPES[full_table_name][column_name]
                    # Ánh xạ kiểu SQL Server sang tên kiểu Spark SQL
                    if sql_type.lower() in ['int', 'bigint', 'smallint', 'tinyint']:
                        col_type = "INT"
                    elif sql_type.lower() in ['decimal', 'numeric', 'float', 'real']:
                        col_type = "FLOAT"
                    elif sql_type.lower() in ['date', 'datetime', 'datetime2', 'smalldatetime']:
                        col_type = "TIMESTAMP"
                    else:
                        col_type = "STRING"
                else:
                    # Mặc định là STRING nếu không tìm thấy thông tin
                    col_type = "STRING"
                    
                columns.append(f"{column_name} {col_type}")
            
            columns_str = ", ".join(columns)
            spark.sql(f"""
                CREATE TABLE {iceberg_table} (
                    {columns_str}
                )
                USING ICEBERG
            """)
        
        # Chuyển đổi kiểu dữ liệu theo thông tin metadata
        transformed_cols = []
        for column_name in after_cols.columns:
            # Xác định kiểu dữ liệu từ metadata
            if full_table_name in TABLE_COLUMN_TYPES and column_name in TABLE_COLUMN_TYPES[full_table_name]:
                sql_type = TABLE_COLUMN_TYPES[full_table_name][column_name]
                spark_type = sql_to_spark_type(sql_type)
                
                # Chuyển đổi an toàn theo kiểu dữ liệu
                transformed_cols.append(
                    when(col(column_name).isNull(), None)
                    .when(col(column_name) == "", None)  # Xử lý chuỗi rỗng
                    .otherwise(col(column_name).cast(spark_type))
                    .alias(column_name)
                )
            else:
                # Giữ nguyên nếu không có thông tin
                transformed_cols.append(col(column_name))
        
        final_data = after_cols.select(*transformed_cols)
        
        # Debug: Hiển thị dữ liệu đã chuyển đổi
        print(f"📊 Transformed data for {table_name}:")
        final_data.printSchema()
        final_data.show(5, truncate=False)
        
        # Ghi dữ liệu vào Iceberg
        try:
            print(f"💾 Writing {record_count} records to {iceberg_table}")
            
            # Chúng ta sử dụng append mode vì đang xử lý CDC events
            final_data.write \
                .format("iceberg") \
                .mode("append") \
                .saveAsTable(iceberg_table)
                
            print(f"✅ Successfully wrote data to {iceberg_table}")
        except Exception as e:
            print(f"❌ Error writing to {iceberg_table}: {str(e)}")
            # Thử hiển thị thêm thông tin lỗi để gỡ lỗi
            print(f"Error details: {type(e).__name__}")

# Chạy stream với foreachBatch
query = df_kafka \
    .writeStream \
    .foreachBatch(process_cdc_events) \
    .option("checkpointLocation", "s3a://iceberg-bucket/checkpoints/multitable") \
    .start()

print("🚀 Stream processing started, awaiting CDC events...")
query.awaitTermination()

# import requests
# import json
# import os
# import time
# import pyodbc
# from pyspark.sql import SparkSession
# from pyspark.sql.functions import from_json, col, lit
# from pyspark.sql.types import StructType, StructField, StringType
# from pyspark.sql.utils import AnalysisException

# # ----------- 1. Tự động bật CDC cho các bảng hợp lệ -----------
# def list_enableable_tables():
#     conn_str = (
#         "DRIVER={ODBC Driver 17 for SQL Server};"
#         "SERVER=192.0.2.14,1433;"
#         "DATABASE=app_db;"
#         "UID=sa;"
#         "PWD=change-me-password"
#     )
#     conn = pyodbc.connect(conn_str)
#     cursor = conn.cursor()

#     cursor.execute("""
#         SELECT s.name AS schema_name, t.name AS table_name
#         FROM sys.tables t
#         JOIN sys.schemas s ON t.schema_id = s.schema_id
#         WHERE t.is_ms_shipped = 0 AND s.name NOT IN ('cdc', 'sys')
#               AND t.name NOT LIKE 'sys%' AND t.name NOT LIKE 'queue_%'
#     """)
#     tables = cursor.fetchall()

#     enabled = []
#     for schema, table in tables:
#         full_table = f"{schema}.{table}"
#         try:
#             print(f"🔁 Enabling CDC for: {full_table}")
#             cursor.execute(f"""
#                 EXEC sys.sp_cdc_enable_table
#                     @source_schema = N'{schema}',
#                     @source_name = N'{table}',
#                     @role_name = NULL;
#             """)
#             conn.commit()
#             enabled.append(full_table)
#         except Exception as e:
#             print(f"❌ Failed to enable CDC for {full_table}: {e}")

#     cursor.execute("SELECT capture_instance FROM cdc.change_tables")
#     cdc_enabled = [row[0] for row in cursor.fetchall()]
#     print("📋 CDC enabled tables:", cdc_enabled)

#     conn.close()
#     return cdc_enabled

# cdc_instances = list_enableable_tables()
# tables_list = ["dbo." + t.split("_", 1)[1] for t in cdc_instances]
# table_include_list = ",".join(tables_list)

# # ----------- 2. Gửi connector Debezium đến Kafka Connect -----------
# CONNECTOR_NAME = "sqlserver"
# CONNECT_URL = "http://localhost:8083/connectors"

# def register_connector():
#     connector_config = {
#         "name": CONNECTOR_NAME,
#         "config": {
#             "connector.class": "io.debezium.connector.sqlserver.SqlServerConnector",
#             "database.hostname": "sqlserver",
#             "database.port": "1433",
#             "database.user": "sa",
#             "database.password": "change-me-password",
#             "database.names": "app_db",
#             "topic.prefix": "app_db",
#             "table.include.list": table_include_list,
#             "snapshot.mode": "initial",
#             "tasks.max": "1",
#             "transforms": "route",
#             "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
#             "transforms.route.regex": "app_db\\.app_db\\.(.*)",
#             "transforms.route.replacement": "app_db.$1",
#             "database.encrypt": "false",
#             "database.trustServerCertificate": "true",
#             "schema.history.internal.kafka.bootstrap.servers": "kafka:29092",
#             "schema.history.internal.kafka.topic": "schema.app_db"
#         }
#     }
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

# # ----------- 3. SparkSession -----------
# os.environ["HADOOP_CONF_DIR"] = os.getenv("HADOOP_CONF_DIR", "/opt/lakehouse/project/conf")
# S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
# S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin123")
# S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://192.0.2.14:9000")

# spark = SparkSession.builder \
#     .appName("CDC_MultiTable_To_Iceberg") \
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
#         "org.apache.iceberg:iceberg-spark-runtime-3.2_2.12:1.1.0," +
#         "org.apache.hadoop:hadoop-aws:3.2.2," +
#         "org.apache.hadoop:hadoop-common:3.2.2," +
#         "org.postgresql:postgresql:42.2.23," +
#         "org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.0," +
#         "com.amazonaws:aws-java-sdk-bundle:1.11.901," +
#         "org.apache.hive:hive-exec:3.1.3," +
#         "org.apache.hive:hive-metastore:3.1.3," +
#         "com.google.guava:guava:27.0.1-jre") \
#     .enableHiveSupport() \
#     .getOrCreate()

# # ----------- 4. Đọc từ Kafka -----------
# df_kafka = spark.readStream \
#     .format("kafka") \
#     .option("kafka.bootstrap.servers", "192.0.2.14:9092") \
#     .option("subscribePattern", "app_db\\.dbo\\..*") \
#     .option("startingOffsets", "earliest") \
#     .option("failOnDataLoss", "false") \
#     .load()

# # ----------- 5. Xử lý CDC stream và ghi vào Iceberg -----------
# def process_cdc_events(df, epoch_id):
#     # Kiểm tra xem batch có dữ liệu không
#     if not df.take(1):
#         return
    
#     # Parse JSON từ Kafka
#     df_parsed = df.selectExpr("topic", "CAST(value AS STRING) AS json_str")
    
#     # Nhóm dữ liệu theo topic
#     topics = df_parsed.select("topic").distinct().collect()
    
#     for row in topics:
#         topic = row["topic"]
#         table_name = topic.split(".")[-1]  # app_db.dbo.table_name -> table_name
#         iceberg_table = f"iceberg.app_db.{table_name}"
#         temp_table = f"iceberg.app_db.{table_name}_temp"
        
#         # Lọc dữ liệu cho topic này
#         df_table = df_parsed.filter(f"topic = '{topic}'")
        
#         # Parse trường payload.after từ JSON
#         df_data = df_table.select(from_json(col("json_str"), "STRUCT<payload: STRUCT<after: STRING>>").alias("data")) \
#             .select("data.payload.after").alias("after")
        
#         # Lấy một bản ghi mẫu để suy ra schema
#         sample_row = df_data.select("after").filter(col("after").isNotNull()).take(1)
#         if not sample_row:
#             print(f"⚠️ No valid data for table {table_name}")
#             continue
        
#         # Parse JSON từ after để suy ra schema
#         sample_json = sample_row[0]["after"]
#         import json as pyjson
#         try:
#             sample_data = pyjson.loads(sample_json)
#             # Suy ra schema động: tất cả cột là STRING
#             schema_fields = [StructField(key, StringType(), True) for key in sample_data.keys()]
#             after_schema = StructType(schema_fields)
#         except Exception as e:
#             print(f"❌ Failed to parse JSON for table {table_name}: {str(e)}")
#             continue
        
#         # Parse after thành struct với schema động
#         df_data = df_data.select(from_json(col("after"), after_schema).alias("after_struct"))
        
#         # Chuyển struct thành các cột
#         after_cols = df_data.select("after_struct.*")
#         if not after_cols.take(1):
#             print(f"⚠️ No data for table {table_name}")
#             continue
        
#         # Debug: In dữ liệu CDC để kiểm tra
#         print(f"📋 CDC data for table {table_name}:")
#         after_cols.show(5, truncate=False)
        
#         # Đếm số lượng bản ghi
#         record_count = after_cols.count()
#         print(f"📊 Processing {record_count} changes for table {table_name}")
        
#         # Lấy schema từ dữ liệu CDC
#         cdc_columns = after_cols.columns
        
#         # Kiểm tra xem bảng Iceberg đã tồn tại chưa
#         table_exists = False
#         try:
#             schema_df = spark.sql(f"DESCRIBE TABLE {iceberg_table}")
#             table_exists = True
#             print(f"✅ Table {iceberg_table} already exists")
#             # Lấy danh sách cột từ schema của bảng, loại bỏ các hàng metadata
#             expected_cols = [row["col_name"] for row in schema_df.collect() 
#                             if not row["col_name"].startswith("#") and row["col_name"] != "" and row["col_name"] != "Not partitioned"]
#             print(f"Expected columns in {iceberg_table}: {expected_cols}")
#         except AnalysisException:
#             print(f"🆕 Creating Iceberg table: {iceberg_table}")
#             # Tạo bảng với schema suy ra từ dữ liệu
#             columns = ", ".join([f"{col} STRING" for col in cdc_columns])
#             spark.sql(f"""
#                 CREATE TABLE {iceberg_table} (
#                     {columns}
#                 )
#                 USING ICEBERG
#             """)
#             expected_cols = cdc_columns
        
#         # Kiểm tra thay đổi schema: nếu có cột bị xóa, tạo bảng mới và ghi đè
#         missing_cols = [col for col in expected_cols if col.lower() not in [c.lower() for c in cdc_columns]]
#         new_cols = [col for col in cdc_columns if col.lower() not in [c.lower() for c in expected_cols]]
        
#         if missing_cols:  # Có cột bị xóa trong dữ liệu CDC
#             print(f"🆕 Detected missing columns {missing_cols}, creating new table for {iceberg_table}")
#             # Tạo bảng tạm với schema mới
#             columns = ", ".join([f"{col} STRING" for col in cdc_columns])
#             spark.sql(f"""
#                 CREATE TABLE {temp_table} (
#                     {columns}
#                 )
#                 USING ICEBERG
#             """)
            
#             # Di chuyển dữ liệu cũ sang bảng mới (bỏ qua các cột bị xóa)
#             if table_exists:
#                 old_data = spark.table(iceberg_table).select(*[col(c) for c in cdc_columns if c in expected_cols])
#                 old_data.write.format("iceberg").mode("append").saveAsTable(temp_table)
            
#             # Xóa bảng cũ và đổi tên bảng mới
#             spark.sql(f"DROP TABLE {iceberg_table}")
#             spark.sql(f"ALTER TABLE {temp_table} RENAME TO {iceberg_table}")
#             expected_cols = cdc_columns
        
#         # Thêm cột mới nếu có
#         if new_cols:
#             for new_col in new_cols:
#                 print(f"🆕 Adding new column {new_col} to {iceberg_table}")
#                 spark.sql(f"ALTER TABLE {iceberg_table} ADD COLUMNS ({new_col} STRING)")
#             expected_cols = expected_cols + new_cols
        
#         # Ánh xạ cột từ dữ liệu CDC sang cột trong bảng Iceberg
#         final_cols = after_cols
#         for col_name in expected_cols:
#             upper_col = col_name.upper()
#             lower_col = col_name.lower()
#             if upper_col in final_cols.columns:
#                 final_cols = final_cols.withColumnRenamed(upper_col, col_name)
#             elif lower_col in final_cols.columns:
#                 final_cols = final_cols.withColumnRenamed(lower_col, col_name)
#             else:
#                 final_cols = final_cols.withColumn(col_name, lit(None).cast("STRING"))
        
#         # Chỉ giữ các cột có trong bảng Iceberg
#         final_cols = final_cols.select(*expected_cols)
        
#         # Ghi dữ liệu vào Iceberg
#         try:
#             print(f"💾 Writing {record_count} records to {iceberg_table}")
#             final_cols.write \
#                 .format("iceberg") \
#                 .mode("append") \
#                 .saveAsTable(iceberg_table)
#         except Exception as e:
#             print(f"❌ Error writing to {iceberg_table}: {str(e)}")

# # Chạy stream với foreachBatch
# query = df_kafka \
#     .writeStream \
#     .foreachBatch(process_cdc_events) \
#     .option("checkpointLocation", "s3a://iceberg-bucket/checkpoints/multitable") \
#     .start()

# print("🚀 Stream processing started, awaiting CDC events...")
# query.awaitTermination()
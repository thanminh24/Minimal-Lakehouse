from fastapi.responses import HTMLResponse
import requests
import pyodbc
import html
import findspark
findspark.init()
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, TimestampType
from pyspark.sql.utils import AnalysisException
from fastapi import FastAPI, HTTPException, File, UploadFile, Form
from pydantic import BaseModel
import uvicorn
import nest_asyncio
import logging
import os
import json
import uuid
import pandas as pd
from datetime import datetime
from contextlib import contextmanager
import tempfile
import shutil
import time
import threading
from typing import Dict, Optional, List
import re

app = FastAPI()

# Configuration
TRINO_ENDPOINT = "http://localhost:8080/v1/statement"
SQLSERVER_CONN_STR = (
    "DRIVER={ODBC Driver 17 for SQL Server};"
    "SERVER=192.0.2.14,1433;"
    "DATABASE=app_db;"
    "UID=sa;PWD=change-me-password"
)
KAFKA_BOOTSTRAP_SERVERS = "192.0.2.14:9092"
KAFKA_CONNECT_URL = "http://localhost:8083/connectors"
CDC_CONNECTOR_NAME = "sqlserver"
os.environ["HADOOP_CONF_DIR"] = os.getenv("HADOOP_CONF_DIR", "/opt/lakehouse/project/conf")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin123")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://192.0.2.14:9000")

# Khởi tạo SparkSession
spark = SparkSession.builder \
    .appName("Metastore Sync") \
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

TABLE_COLUMN_TYPES = {}

def get_table_column_types():
    conn = pyodbc.connect(SQLSERVER_CONN_STR)
    cursor = conn.cursor()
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

def is_dml_query(sql_query: str):
    """Check if the query is a DML query (INSERT, UPDATE, DELETE, MERGE)."""
    query = sql_query.strip().upper()
    return (query.startswith("INSERT") or 
            query.startswith("UPDATE") or 
            query.startswith("DELETE") or 
            query.startswith("MERGE"))

def extract_table_name(sql_query: str):
    query = sql_query.strip().upper()
    patterns = {
        "INSERT": r"INSERT INTO\s+([^\s(]+)",
        "UPDATE": r"UPDATE\s+([^\s]+)",
        "DELETE": r"DELETE FROM\s+([^\s]+)",
        "MERGE": r"MERGE INTO\s+([^\s]+)"
    }
    for key, pattern in patterns.items():
        if query.startswith(key):
            match = re.search(pattern, query)
            if match:
                table_name = match.group(1).lower()
                if '.' not in table_name:
                    table_name = f"dbo.{table_name}"
                return table_name
    return None

def is_cdc_enabled(table_name: str):
    try:
        schema, table = table_name.split('.')
    except ValueError:
        return False
    conn = pyodbc.connect(SQLSERVER_CONN_STR)
    cursor = conn.cursor()
    cursor.execute("""
        SELECT is_tracked_by_cdc
        FROM sys.tables t
        JOIN sys.schemas s ON t.schema_id = s.schema_id
        WHERE s.name = ? AND t.name = ?
    """, (schema, table))
    result = cursor.fetchone()
    conn.close()
    if result:
        return result[0] == 1
    return False

def execute_sqlserver_query(sql_query: str):
    """
    Execute SQL Server query with automatic CDC detection.
    For DML queries (INSERT, UPDATE, DELETE, MERGE), it checks if CDC is enabled.
    """
    try:
        conn = pyodbc.connect(SQLSERVER_CONN_STR, autocommit=True)
        cursor = conn.cursor()
        cursor.execute(sql_query)
        conn.commit()
        
        # Try to fetch results (for SELECT queries)
        try:
            rows = cursor.fetchall()
            columns = [col[0] for col in cursor.description]
            output = ["\t".join(columns)]
            for row in rows:
                output.append("\t".join(str(cell) if cell is not None else "NULL" for cell in row))
            result = "\n".join(output)
        except pyodbc.ProgrammingError:
            result = f"Query OK. {cursor.rowcount} row(s) affected."
        
        cursor.close()
        conn.close()
        
        # For DML queries, update table metadata
        if is_dml_query(sql_query):
            global TABLE_COLUMN_TYPES
            TABLE_COLUMN_TYPES = get_table_column_types()
        
        # For CDC enabled tables and DML queries, return CDC info
        table_name = extract_table_name(sql_query)
        is_cdc = False
        if is_dml_query(sql_query) and table_name and is_cdc_enabled(table_name):
            is_cdc = True
        
        return result, None, is_cdc
    except Exception as e:
        return None, f"SQL Server Error: {str(e)}", False

def execute_trino_query(sql_query: str):
    try:
        headers = {"X-Trino-User": "fastapi"}
        response = requests.post(TRINO_ENDPOINT, data=sql_query, headers=headers)
        if response.status_code != 200:
            return None, f"Trino HTTP error: {response.status_code}", False
        result = response.json()
        if result.get("error"):
            return None, f"Trino Error: {result['error'].get('message')}", False
        data = []
        columns = result.get("columns")
        if result.get("data"):
            data.extend(result["data"])
        next_uri = result.get("nextUri")
        while next_uri:
            next_res = requests.get(next_uri)
            if next_res.status_code != 200:
                return None, f"Trino HTTP error on nextUri: {next_res.status_code}", False
            batch = next_res.json()
            if batch.get("error"):
                return None, f"Trino Error: {batch['error'].get('message')}", False
            if batch.get("data"):
                data.extend(batch["data"])
            next_uri = batch.get("nextUri")
        output_lines = []
        if columns:
            output_lines.append("\t".join(col["name"] for col in columns))
        for row in data:
            output_lines.append("\t".join(str(cell) if cell is not None else "NULL" for cell in row))
        return "\n".join(output_lines), None, False
    except Exception as e:
        return None, f"Trino Exception: {str(e)}", False

def sql_to_spark_type(sql_type):
    type_mapping = {
        'int': IntegerType(),
        'bigint': IntegerType(),
        'smallint': IntegerType(),
        'tinyint': IntegerType(),
        'decimal': FloatType(),
        'numeric': FloatType(),
        'float': FloatType(),
        'real': FloatType(),
        'date': TimestampType(),
        'datetime': TimestampType(),
        'datetime2': TimestampType(),
        'smalldatetime': TimestampType(),
        'char': StringType(),
        'varchar': StringType(),
        'nvarchar': StringType(),
        'nchar': StringType(),
        'text': StringType(),
        'ntext': StringType(),
    }
    return type_mapping.get(sql_type.lower(), StringType())

def process_cdc_events(df, epoch_id):
    if not df.take(1):
        return
    df_parsed = df.selectExpr("topic", "CAST(value AS STRING) AS json_str")
    topics = df_parsed.select("topic").distinct().collect()
    for row in topics:
        topic = row["topic"]
        table_name = topic.split(".")[-1]
        full_table_name = f"dbo.{table_name}"
        iceberg_table = f"iceberg.app_db.{table_name}"
        df_table = df_parsed.filter(f"topic = '{topic}'")
        df_data = df_table.select(from_json(col("json_str"), "STRUCT<payload: STRUCT<after: STRING>>").alias("data")) \
            .select("data.payload.after").alias("after")
        sample_row = df_data.select("after").filter(col("after").isNotNull()).take(1)
        if not sample_row:
            print(f"⚠️ No valid data for table {table_name}")
            continue
        sample_json = sample_row[0]["after"]
        try:
            sample_data = json.loads(sample_json)
            schema_fields = [StructField(key, StringType(), True) for key in sample_data.keys()]
            after_schema = StructType(schema_fields)
        except Exception as e:
            print(f"❌ Failed to parse JSON for table {table_name}: {str(e)}")
            continue
        df_data = df_data.select(from_json(col("after"), after_schema).alias("after_struct"))
        after_cols = df_data.select("after_struct.*")
        if not after_cols.take(1):
            print(f"⚠️ No data for table {table_name}")
            continue
        print(f"📋 CDC data for table {table_name}:")
        after_cols.show(5, truncate=False)
        record_count = after_cols.count()
        print(f"📊 Processing {record_count} changes for table {table_name}")
        try:
            spark.sql(f"SELECT 1 FROM {iceberg_table} LIMIT 1")
            print(f"✅ Table {iceberg_table} exists")
        except AnalysisException:
            print(f"🆕 Creating Iceberg table: {iceberg_table}")
            columns = []
            for column_name in after_cols.columns:
                if full_table_name in TABLE_COLUMN_TYPES and column_name in TABLE_COLUMN_TYPES[full_table_name]:
                    sql_type = TABLE_COLUMN_TYPES[full_table_name][column_name]
                    if sql_type.lower() in ['int', 'bigint', 'smallint', 'tinyint']:
                        col_type = "INT"
                    elif sql_type.lower() in ['decimal', 'numeric', 'float', 'real']:
                        col_type = "FLOAT"
                    elif sql_type.lower() in ['date', 'datetime', 'datetime2', 'smalldatetime']:
                        col_type = "TIMESTAMP"
                    else:
                        col_type = "STRING"
                else:
                    col_type = "STRING"
                columns.append(f"{column_name} {col_type}")
            columns_str = ", ".join(columns)
            spark.sql(f"""
                CREATE TABLE {iceberg_table} (
                    {columns_str}
                )
                USING ICEBERG
            """)
        transformed_cols = []
        for column_name in after_cols.columns:
            if full_table_name in TABLE_COLUMN_TYPES and column_name in TABLE_COLUMN_TYPES[full_table_name]:
                sql_type = TABLE_COLUMN_TYPES[full_table_name][column_name]
                spark_type = sql_to_spark_type(sql_type)
                transformed_cols.append(
                    when(col(column_name).isNull(), None)
                    .when(col(column_name) == "", None)
                    .otherwise(col(column_name).cast(spark_type))
                    .alias(column_name)
                )
            else:
                transformed_cols.append(col(column_name))
        final_data = after_cols.select(*transformed_cols)
        print(f"📊 Transformed data for {table_name}:")
        final_data.printSchema()
        final_data.show(5, truncate=False)
        try:
            print(f"💾 Writing {record_count} records to {iceberg_table}")
            final_data.write \
                .format("iceberg") \
                .mode("append") \
                .saveAsTable(iceberg_table)
            print(f"✅ Successfully wrote data to {iceberg_table}")
        except Exception as e:
            print(f"❌ Error writing to {iceberg_table}: {str(e)}")
            print(f"Error details: {type(e).__name__}")

def start_cdc_stream():
    global TABLE_COLUMN_TYPES
    TABLE_COLUMN_TYPES = get_table_column_types()
    df_kafka = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribePattern", "app_db\\.dbo\\..*") \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()
    query = df_kafka \
        .writeStream \
        .foreachBatch(process_cdc_events) \
        .option("checkpointLocation", "s3a://iceberg-bucket/checkpoints/multitable") \
        .start()
    print("🚀 CDC Stream processing started, awaiting CDC events...")
    return query

def list_enableable_tables():
    """List tables that can be enabled for CDC."""
    conn = pyodbc.connect(SQLSERVER_CONN_STR)
    cursor = conn.cursor()
    # Query the CDC enabled tables
    cursor.execute("""
        SELECT name FROM sys.tables 
        WHERE is_tracked_by_cdc = 1 
        AND SCHEMA_NAME(schema_id) NOT IN ('cdc', 'sys')
    """)
    tables = ["dbo_" + row[0] for row in cursor.fetchall()]
    conn.close()
    return tables

@app.get("/", response_class=HTMLResponse)
def index():
    return """<!DOCTYPE html>
<html>
<head>
    <title>SQL Query Interface</title>
    <style>
        body { font-family: Arial, sans-serif; margin: 20px; }
        pre { background-color: #f5f5f5; padding: 10px; border-radius: 5px; }
        .error { color: red; }
        .success { color: green; }
    </style>
</head>
<body>
    <h1>SQL Query Interface with CDC to Iceberg Integration</h1>
    <form action="/execute" method="post">
        <label for="engine">Select Engine:</label>
        <select name="engine" id="engine">
            <option value="trino">Trino</option>
            <option value="sqlserver">SQL Server</option>
        </select>
        <br><br>
        <label for="sql">SQL Query:</label><br>
        <textarea id="sql" name="sql" rows="10" cols="80"></textarea>
        <br><br>
        <button type="submit">Run Query</button>
    </form>
</body>
</html>"""

@app.post("/execute", response_class=HTMLResponse)
def execute(sql: str = Form(...), engine: str = Form(...)):
    engine = engine.lower()
    if engine == "trino":
        output, error, is_cdc = execute_trino_query(sql)
    elif engine == "sqlserver":
        output, error, is_cdc = execute_sqlserver_query(sql)
    else:
        output, error, is_cdc = None, "Unknown engine", False
    
    safe_sql = html.escape(sql)
    safe_output = html.escape(output) if output else ""
    safe_error = html.escape(error) if error else ""
    
    cdc_message = ""
    if engine == "sqlserver" and output and not error and is_cdc:
        cdc_message = """
        <div class="success">
            <p><strong>CDC Synchronization:</strong> Changes will be synchronized to Iceberg tables.</p>
        </div>
        """
    
    return f"""<!DOCTYPE html>
<html>
<head>
    <title>SQL Result</title>
    <style>
        body {{ font-family: Arial, sans-serif; margin: 20px; }}
        pre {{ background-color: #f5f5f5; padding: 10px; border-radius: 5px; }}
        .error {{ color: red; }}
        .success {{ color: green; }}
    </style>
</head>
<body>
    <h1>SQL Query Interface with CDC to Iceberg Integration</h1>
    <form action='/execute' method='post'>
        <label for='engine'>Engine:</label>
        <select name='engine'>
            <option value='trino' {'selected' if engine == 'trino' else ''}>Trino</option>
            <option value='sqlserver' {'selected' if engine == 'sqlserver' else ''}>SQL Server</option>
        </select><br><br>
        <textarea name='sql' rows='10' cols='80'>{safe_sql}</textarea><br><br>
        <button type='submit'>Execute</button>
    </form>
    <hr>
    <h2>Output</h2>
    <pre>{safe_output}</pre>
    {cdc_message}
    <h2>Error</h2>
    <pre class='error'>{safe_error}</pre>
</body>
</html>"""

cdc_stream_query = None

@app.on_event("startup")
def startup_event():
    global cdc_stream_query
    global TABLE_COLUMN_TYPES
    TABLE_COLUMN_TYPES = get_table_column_types()
    
    # Register Kafka Connect CDC connector
    def register_connector():
        cdc_instances = list_enableable_tables()
        tables_list = ["dbo." + t.split("_", 1)[1] for t in cdc_instances]
        table_include_list = ",".join(tables_list)
        
        connector_config = {
            "name": CDC_CONNECTOR_NAME,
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
        try:
            exists = requests.get(f"{KAFKA_CONNECT_URL}/{CDC_CONNECTOR_NAME}")
            if exists.status_code != 200:
                print(f"→ Đăng ký connector mới: {CDC_CONNECTOR_NAME}")
                res = requests.post(KAFKA_CONNECT_URL, headers=headers, data=json.dumps(connector_config))
                print(f"Connector registration status: {res.status_code}")
                if res.status_code >= 400:
                    print(f"Error registering connector: {res.text}")
            else:
                print(f"✓ Connector {CDC_CONNECTOR_NAME} đã tồn tại.")
        except Exception as e:
            print(f"Error registering connector: {str(e)}")
    
    # Start CDC streaming
    def start_stream():
        global cdc_stream_query
        # First register the connector
        try:
            register_connector()
            time.sleep(5)  # Give the connector some time to initialize
        except Exception as e:
            print(f"Error registering connector: {str(e)}")
        
        # Then start the stream
        try:
            cdc_stream_query = start_cdc_stream()
        except Exception as e:
            print(f"Error starting CDC stream: {str(e)}")
    
    thread = threading.Thread(target=start_stream)
    thread.daemon = True
    thread.start()

@app.on_event("shutdown")
def shutdown_event():
    global cdc_stream_query
    if cdc_stream_query:
        cdc_stream_query.stop()
        print("CDC stream processing stopped")

if __name__ == "__main__":
    nest_asyncio.apply()
    uvicorn.run(app, host="0.0.0.0", port=8000)
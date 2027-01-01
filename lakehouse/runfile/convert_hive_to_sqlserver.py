from pyspark.sql import SparkSession
import pyodbc
from pyspark.sql.types import IntegerType, LongType, StringType

# Khởi tạo SparkSession kết nối Hive Metastore (Iceberg)
spark = SparkSession.builder \
    .appName("Export Iceberg to SQLServer") \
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

# Kết nối SQL Server
conn = pyodbc.connect("DRIVER={ODBC Driver 17 for SQL Server};SERVER=192.0.2.14,1433;DATABASE=app_db;UID=sa;PWD=change-me-password")
cursor = conn.cursor()

# Lấy 5 bảng bất kỳ từ iceberg.app_db
tables = spark.sql("SHOW TABLES IN iceberg.app_db").limit(5).collect()

for t in tables:
    tbl = t.tableName
    df = spark.sql(f"SELECT * FROM iceberg.app_db.{tbl}").limit(1000)
    print(f"👉 Exporting: {tbl}")

    # Mapping kiểu dữ liệu
    cols = []
    for f in df.schema.fields:
        if isinstance(f.dataType, IntegerType):
            sqltype = "INT"
        elif isinstance(f.dataType, LongType):
            sqltype = "BIGINT"
        elif isinstance(f.dataType, StringType):
            sqltype = "NVARCHAR(MAX)"
        else:
            sqltype = "NVARCHAR(MAX)"
        cols.append(f"[{f.name}] {sqltype}")

    # Tạo bảng SQL Server
    ddl = f"IF OBJECT_ID('{tbl}', 'U') IS NOT NULL DROP TABLE {tbl}; CREATE TABLE {tbl} ({', '.join(cols)});"
    cursor.execute(ddl)
    conn.commit()

    # Ghi dữ liệu
    for row in df.collect():
        values = tuple(row)
        placeholders = ",".join(["?"] * len(values))
        cursor.execute(f"INSERT INTO {tbl} VALUES ({placeholders})", values)
    conn.commit()

    print(f"✅ Done: {tbl}")

cursor.close()
conn.close()
print("🎉 Completed transfer from Iceberg to SQL Server.")
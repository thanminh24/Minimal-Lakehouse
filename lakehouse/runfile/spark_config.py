from fastapi import FastAPI, File, UploadFile, HTTPException, Depends, Form
from pyspark.sql import SparkSession
import findspark
import os
import uuid
import pandas as pd
from pyspark.sql.functions import col
from pyspark.sql.types import StringType, IntegerType, FloatType, TimestampType
from pydantic import BaseModel
import datetime
import logging

# Kh?i t?o ?ng d?ng FastAPI
app = FastAPI()

# C?u hình logging
log_dir = "logs"
if not os.path.exists(log_dir):
    os.makedirs(log_dir)
log_file = os.path.join(log_dir, f"api_log_{datetime.datetime.now().strftime('%Y%m%d')}.log")
logging.basicConfig(filename=log_file, level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

# Kh?i t?o SparkSession
def get_spark_session():
    try:
        findspark.init()
    except Exception as e:
        logging.error(f"Failed to initialize Spark with findspark: {str(e)}")
        raise HTTPException(status_code=500, detail="Spark is not properly installed or configured.")
    try:
        spark = SparkSession.builder \
          .remote("sc://192.0.2.15:15002") \
          .getOrCreate()
        return spark
    except Exception as e:
        logging.error(f"Failed to create SparkSession: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Failed to create SparkSession: {str(e)}")

# Hàm chuy?n d?i ki?u d? li?u
def spark_type_to_string(spark_type):
    type_map = {StringType(): "string", IntegerType(): "integer", FloatType(): "float", TimestampType(): "timestamp"}
    return type_map.get(spark_type, "string")

def string_to_spark_type(string_type):
    type_map = {"string": StringType(), "integer": IntegerType(), "float": FloatType(), "timestamp": TimestampType()}
    return type_map.get(string_type.lower(), StringType())

# Luu tr? t?m DataFrame
temp_dataframes = {}

# Model cho c?p nh?t c?t
class ColumnUpdateRequest(BaseModel):
    old_name: str
    new_name: str
    new_type: str

# Endpoint d? upload và preview file
@app.post("/upload/{schema_name}/{table_name}")
async def upload_file(schema_name: str, table_name: str, file: UploadFile = File(...), spark=Depends(get_spark_session)):
    try:
        file_suffix = os.path.splitext(file.filename)[-1].lower()
        temp_path = f"/tmp/{uuid.uuid4()}_{file.filename}"
        with open(temp_path, "wb") as f:
            f.write(await file.read())

        format_map = {".csv": "csv", ".parquet": "parquet", ".orc": "orc", ".json": "json", ".avro": "avro", ".xlsx": "excel", ".xls": "excel"}
        detected_format = format_map.get(file_suffix)
        if not detected_format:
            raise HTTPException(status_code=400, detail=f"Unsupported file format: {file_suffix}")

        if detected_format == "csv":
            df = spark.read.option("header", "true").option("inferSchema", "true").option("encoding", "utf-8").csv(f"file://{temp_path}")
        elif detected_format == "json":
            df = spark.read.option("multiLine", "true").json(f"file://{temp_path}")
        elif detected_format == "excel":
            pandas_df = pd.read_excel(temp_path, engine="openpyxl", sheet_name=0)
            pandas_df.columns = [str(col).replace(" ", "_").replace("/", "_").replace("(", "").replace(")", "").replace(",", "_") for col in pandas_df.columns]
            try:
                df = spark.createDataFrame(pandas_df)
            except Exception as e:
                if "Can not merge type" in str(e):
                    pandas_df = pandas_df.astype(str).replace("nan", "")
                    df = spark.createDataFrame(pandas_df)
                else:
                    raise e
        else:
            df = getattr(spark.read, detected_format)(f"file://{temp_path}")

        temp_key = f"{schema_name}.{table_name}"
        temp_dataframes[temp_key] = (df, temp_path)

        schema_info = [{"name": f.name, "type": spark_type_to_string(f.dataType)} for f in df.schema.fields]
        sample_data = df.limit(5).collect()
        sample_rows = [{field.name: str(row[field.name]) for field in df.schema.fields} for row in sample_data]

        # HTML don gi?n
        html_content = f"""
        <h2>Preview: {schema_name}.{table_name}</h2>
        <p>File: {file.filename}</p>
        <table border="1" style="border-collapse: collapse;">
            <tr>
        """
        for field in schema_info:
            html_content += f"<th>{field['name']} ({field['type']})</th>"
        html_content += "</tr>"
        for row in sample_data:
            html_content += "<tr>"
            for field in schema_info:
                html_content += f"<td>{row[field.name]}</td>"
            html_content += "</tr>"
        html_content += "</table>"
        html_content += f"<form action=\"/confirm/{schema_name}/{table_name}\" method=\"post\"><button type=\"submit\">Save to Hive</button></form>"

        return {"html": html_content}

    except Exception as e:
        logging.error(f"Error creating table preview: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error creating table preview: {str(e)}")

# Endpoint d? c?p nh?t c?t
@app.post("/update-column/{schema_name}/{table_name}")
async def update_column(schema_name: str, table_name: str, request: ColumnUpdateRequest, spark=Depends(get_spark_session)):
    try:
        temp_key = f"{schema_name}.{table_name}"
        if temp_key not in temp_dataframes:
            raise HTTPException(status_code=400, detail="No temporary data found for this table. Please upload again.")
        df, temp_path = temp_dataframes[temp_key]
        if request.old_name not in df.columns:
            raise HTTPException(status_code=400, detail=f"Column {request.old_name} does not exist.")
        df = df.withColumnRenamed(request.old_name, request.new_name)
        spark_type = string_to_spark_type(request.new_type)
        df = df.withColumn(request.new_name, col(request.new_name).cast(spark_type))
        temp_dataframes[temp_key] = (df, temp_path)
        logging.info(f"Updated column {request.old_name} to {request.new_name} with type {request.new_type}")
        return {"message": "Column updated successfully"}
    except Exception as e:
        logging.error(f"Error updating column: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error updating column: {str(e)}")

# Endpoint d? luu b?ng
@app.post("/confirm/{schema_name}/{table_name}")
async def confirm_table(schema_name: str, table_name: str, spark=Depends(get_spark_session)):
    try:
        temp_key = f"{schema_name}.{table_name}"
        if temp_key not in temp_dataframes:
            raise HTTPException(status_code=400, detail="No temporary data found for this table. Please upload again.")
        df, temp_path = temp_dataframes[temp_key]
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema_name}")
        full_table_name = f"{schema_name}.{table_name}"
        df.write.format("iceberg").mode("overwrite").saveAsTable(full_table_name)
        if os.path.exists(temp_path):
            os.remove(temp_path)
        del temp_dataframes[temp_key]
        logging.info(f"Saved table {full_table_name} to Hive")
        return {"message": f"Table {full_table_name} saved successfully"}
    except Exception as e:
        logging.error(f"Error saving table: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error saving table: {str(e)}")
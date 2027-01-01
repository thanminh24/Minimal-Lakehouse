import findspark
findspark.init()
from pyspark.sql import SparkSession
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
from fastapi.responses import HTMLResponse
from contextlib import contextmanager
import tempfile
import shutil
from typing import Dict, Optional

# Thiết lập biến môi trường để tránh hard-code thông tin nhạy cảm
os.environ["HADOOP_CONF_DIR"] = os.getenv("HADOOP_CONF_DIR", "/opt/lakehouse/project/conf")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin123")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://192.0.2.14:9000")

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
        "com.amazonaws:aws-java-sdk-bundle:1.11.901,"
        "org.apache.hive:hive-exec:3.1.3,"
        "org.apache.hive:hive-metastore:3.1.3,"
        "com.google.guava:guava:27.0.1-jre") \
    .enableHiveSupport() \
    .getOrCreate()

# Khởi tạo FastAPI
app = FastAPI(title="Iceberg Management API")

# Khởi tạo biến preview_tables
preview_tables: Dict[str, dict] = {}

# Định nghĩa schema cho dữ liệu
class Record(BaseModel):
    id: int
    name: str

# Hàm tiện ích để quản lý file tạm
@contextmanager
def temp_file(filename: str):
    temp_dir = tempfile.mkdtemp()
    temp_path = os.path.join(temp_dir, filename)
    try:
        yield temp_path
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)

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

# Tách HTML ra file riêng (ở đây giữ nguyên để demo, nhưng nên tách trong thực tế)
@app.get("/", response_class=HTMLResponse)
async def upload_form():
    # Giữ nguyên HTML như code gốc
    return """
    <!DOCTYPE html>
    <html>
    <head>
        <title>Upload to Iceberg</title>
        <style>
            body { font-family: Arial, sans-serif; margin: 20px; line-height: 1.6; }
            .container { max-width: 1000px; margin: 0 auto; }
            .card { border: 1px solid #ddd; padding: 20px; margin: 10px 0; border-radius: 5px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }
            button { padding: 10px 15px; background: #4CAF50; color: white; border: none; cursor: pointer; margin-right: 10px; border-radius: 4px; }
            button:hover { background: #3e8e41; }
            pre { background: #f5f5f5; padding: 10px; overflow: auto; border-radius: 4px; }
            table { border-collapse: collapse; width: 100%; margin-bottom: 15px; }
            th, td { border: 1px solid #ddd; padding: 8px; text-align: left; }
            th { background-color: #f2f2f2; }
            .sheet-card { margin-top: 20px; border: 1px solid #eee; padding: 15px; border-radius: 4px; }
            .input-group { margin-bottom: 15px; }
            .input-group label { display: block; margin-bottom: 5px; font-weight: bold; }
            .input-group input, .input-group select { width: 100%; padding: 8px; border: 1px solid #ddd; border-radius: 4px; }
            .column-editor { margin-top: 20px; }
            .error { color: red; }
            .success { color: green; }
        </style>
    </head>
    <body>
        <div class="container">
            <h1>Upload File to Iceberg</h1>
            <div class="card">
                <div class="input-group">
                    <label for="schema">Schema Name:</label>
                    <input type="text" id="schema" placeholder="Enter schema name">
                </div>
                <div class="input-group">
                    <label for="table">Table Name (for flat files):</label>
                    <input type="text" id="table" placeholder="Enter table name">
                </div>
                <div class="input-group">
                    <label for="file">Select File:</label>
                    <input type="file" id="file" accept=".csv,.xlsx,.xls,.parquet,.orc,.json,.avro">
                    <p><small>Supported formats: CSV, Excel, Parquet, ORC, JSON, Avro</small></p>
                </div>
                <button type="button" onclick="uploadFile()">Upload & Preview</button>
            </div>

            <!-- Flat file preview -->
            <div id="flatFilePreview" class="card" style="display:none;">
                <h2>File Preview</h2>
                <div class="input-group">
                    <label for="finalSchema">Schema Name:</label>
                    <input type="text" id="finalSchema">
                </div>
                <div class="input-group">
                    <label for="finalTable">Table Name:</label>
                    <input type="text" id="finalTable">
                </div>

                <h3>Sample Data</h3>
                <div id="sampleDataContainer"></div>

                <div class="column-editor">
                    <h3>Column Mapping</h3>
                    <p>Edit column names if needed:</p>
                    <div id="columnMappingContainer"></div>
                </div>

                <button type="button" onclick="commitFlatFile()">Commit Table</button>
            </div>

            <!-- Excel file preview -->
            <div id="excelFilePreview" class="card" style="display:none;">
                <h2>Excel File Preview</h2>
                <div class="input-group">
                    <label for="excelSchema">Schema Name:</label>
                    <input type="text" id="excelSchema">
                </div>

                <h3>Sheets</h3>
                <div id="sheetsContainer"></div>

                <button type="button" onclick="commitAllSheets()">Commit All Sheets</button>
            </div>

            <div id="resultContainer" class="card" style="display:none;">
                <h2>Result</h2>
                <pre id="result"></pre>
            </div>
        </div>

        <script>
        let currentPreview = null;
        let currentTableId = null;

        async function uploadFile() {
            const schemaInput = document.getElementById('schema');
            const tableInput = document.getElementById('table');
            const fileInput = document.getElementById('file');

            if (fileInput.files.length === 0) {
                alert("Please select a file");
                return;
            }

            const formData = new FormData();
            formData.append("file", fileInput.files[0]);

            if (schemaInput.value) {
                formData.append("schema_name", schemaInput.value);
            }

            if (tableInput.value) {
                formData.append("table_name", tableInput.value);
            }

            try {
                const response = await fetch('/preview', {
                    method: "POST",
                    body: formData
                });

                if (!response.ok) {
                    const error = await response.json();
                    throw new Error(error.detail || 'An error occurred');
                }

                const result = await response.json();
                currentPreview = result;

                // Hide both previews first
                document.getElementById('flatFilePreview').style.display = 'none';
                document.getElementById('excelFilePreview').style.display = 'none';

                if (result.file_type === 'flat') {
                    displayFlatFilePreview(result);
                } else if (result.file_type === 'excel') {
                    displayExcelPreview(result);
                }

                document.getElementById('resultContainer').style.display = 'none';

            } catch (error) {
                alert(`Error: ${error.message}`);
                console.error(error);
            }
        }

        function displayFlatFilePreview(data) {
            currentTableId = data.table_id;

            // Set the schema and table name values
            document.getElementById('finalSchema').value = data.schema;
            document.getElementById('finalTable').value = data.table_name;

            // Display sample data
            const sampleContainer = document.getElementById('sampleDataContainer');
            if (data.sample && data.sample.length > 0) {
                const table = document.createElement('table');

                // Create header row
                const thead = document.createElement('thead');
                const headerRow = document.createElement('tr');

                for (const col of data.columns) {
                    const th = document.createElement('th');
                    th.textContent = col.name;
                    headerRow.appendChild(th);
                }

                thead.appendChild(headerRow);
                table.appendChild(thead);

                // Create data rows
                const tbody = document.createElement('tbody');
                for (const row of data.sample) {
                    const tr = document.createElement('tr');

                    for (const col of data.columns) {
                        const td = document.createElement('td');
                        td.textContent = row[col.name];
                        tr.appendChild(td);
                    }

                    tbody.appendChild(tr);
                }

                table.appendChild(tbody);
                sampleContainer.innerHTML = '';
                sampleContainer.appendChild(table);
            }

            // Display column mapping editor
            const mappingContainer = document.getElementById('columnMappingContainer');
            mappingContainer.innerHTML = '';

            const columnTable = document.createElement('table');
            const thead = document.createElement('thead');
            const headerRow = document.createElement('tr');

            const thOriginal = document.createElement('th');
            thOriginal.textContent = 'Original Column';
            headerRow.appendChild(thOriginal);

            const thType = document.createElement('th');
            thType.textContent = 'Data Type';
            headerRow.appendChild(thType);

            const thNew = document.createElement('th');
            thNew.textContent = 'New Column Name';
            headerRow.appendChild(thNew);

            thead.appendChild(headerRow);
            columnTable.appendChild(thead);

            const tbody = document.createElement('tbody');
            for (const col of data.columns) {
                const tr = document.createElement('tr');

                const tdOriginal = document.createElement('td');
                tdOriginal.textContent = col.name;
                tr.appendChild(tdOriginal);

                const tdType = document.createElement('td');
                tdType.textContent = col.type;
                tr.appendChild(tdType);

                const tdNew = document.createElement('td');
                const input = document.createElement('input');
                input.type = 'text';
                input.value = col.name;
                input.dataset.original = col.name;
                input.className = 'column-rename';
                tdNew.appendChild(input);
                tr.appendChild(tdNew);

                tbody.appendChild(tr);
            }

            columnTable.appendChild(tbody);
            mappingContainer.appendChild(columnTable);

            // Show the flat file preview section
            document.getElementById('flatFilePreview').style.display = 'block';
        }

        function displayExcelPreview(data) {
            // Set the schema name
            document.getElementById('excelSchema').value = data.schema_name;

            // Display sheets
            const sheetsContainer = document.getElementById('sheetsContainer');
            sheetsContainer.innerHTML = '';

            data.sheets.forEach((sheet, index) => {
                const sheetDiv = document.createElement('div');
                sheetDiv.className = 'sheet-card';

                const sheetHeader = document.createElement('h4');
                sheetHeader.textContent = `Sheet: ${sheet.sheet_name}`;
                sheetDiv.appendChild(sheetHeader);

                // Table name input
                const tableNameDiv = document.createElement('div');
                tableNameDiv.className = 'input-group';

                const tableNameLabel = document.createElement('label');
                tableNameLabel.textContent = 'Table Name:';
                tableNameDiv.appendChild(tableNameLabel);

                const tableNameInput = document.createElement('input');
                tableNameInput.type = 'text';
                tableNameInput.value = sheet.table_name;
                tableNameInput.dataset.sheetIndex = index;
                tableNameInput.className = 'sheet-table-name';
                tableNameDiv.appendChild(tableNameInput);

                sheetDiv.appendChild(tableNameDiv);

                // Sample data table
                if (sheet.sample && sheet.sample.length > 0) {
                    const sampleTable = document.createElement('table');

                    // Header
                    const thead = document.createElement('thead');
                    const headerRow = document.createElement('tr');

                    for (const col of sheet.columns) {
                        const th = document.createElement('th');
                        th.textContent = col.name;
                        headerRow.appendChild(th);
                    }

                    thead.appendChild(headerRow);
                    sampleTable.appendChild(thead);

                    // Data rows
                    const tbody = document.createElement('tbody');
                    for (const row of sheet.sample) {
                        const tr = document.createElement('tr');

                        for (const col of sheet.columns) {
                            const td = document.createElement('td');
                            td.textContent = row[col.name];
                            tr.appendChild(td);
                        }

                        tbody.appendChild(tr);
                    }

                    sampleTable.appendChild(tbody);
                    sheetDiv.appendChild(sampleTable);
                }

                // Column mapping
                const columnMappingDiv = document.createElement('div');
                columnMappingDiv.className = 'column-editor';

                const columnMappingTitle = document.createElement('h4');
                columnMappingTitle.textContent = 'Column Mapping';
                columnMappingDiv.appendChild(columnMappingTitle);

                const columnTable = document.createElement('table');
                const colThead = document.createElement('thead');
                const colHeaderRow = document.createElement('tr');

                const thOriginal = document.createElement('th');
                thOriginal.textContent = 'Original Column';
                colHeaderRow.appendChild(thOriginal);

                const thType = document.createElement('th');
                thType.textContent = 'Data Type';
                colHeaderRow.appendChild(thType);

                const thNew = document.createElement('th');
                thNew.textContent = 'New Column Name';
                colHeaderRow.appendChild(thNew);

                colThead.appendChild(colHeaderRow);
                columnTable.appendChild(colThead);

                const colTbody = document.createElement('tbody');
                for (const col of sheet.columns) {
                    const tr = document.createElement('tr');

                    const tdOriginal = document.createElement('td');
                    tdOriginal.textContent = col.name;
                    tr.appendChild(tdOriginal);

                    const tdType = document.createElement('td');
                    tdType.textContent = col.type;
                    tr.appendChild(tdType);

                    const tdNew = document.createElement('td');
                    const input = document.createElement('input');
                    input.type = 'text';
                    input.value = col.name;
                    input.dataset.original = col.name;
                    input.dataset.sheetIndex = index;
                    input.className = 'column-rename';
                    tdNew.appendChild(input);
                    tr.appendChild(tdNew);

                    colTbody.appendChild(tr);
                }

                columnTable.appendChild(colTbody);
                columnMappingDiv.appendChild(columnTable);
                sheetDiv.appendChild(columnMappingDiv);

                // Commit button for individual sheet
                const commitBtn = document.createElement('button');
                commitBtn.textContent = 'Commit This Sheet';
                commitBtn.onclick = () => commitSingleSheet(sheet.table_id, index);
                sheetDiv.appendChild(commitBtn);

                sheetsContainer.appendChild(sheetDiv);
            });

            // Show the Excel preview section
            document.getElementById('excelFilePreview').style.display = 'block';
        }

        async function commitFlatFile() {
            if (!currentTableId) {
                alert("No preview data available");
                return;
            }

            try {
                const schema = document.getElementById('finalSchema').value;
                const table = document.getElementById('finalTable').value;

                if (!schema || !table) {
                    alert("Schema and table name are required");
                    return;
                }

                // Collect column mappings
                const columnInputs = document.querySelectorAll('#columnMappingContainer .column-rename');
                const columnMappings = {};

                columnInputs.forEach(input => {
                    const original = input.dataset.original;
                    const newName = input.value.trim();

                    if (newName && newName !== original) {
                        columnMappings[original] = newName;
                    } else {
                        columnMappings[original] = original;
                    }
                });

                // Prepare form data
                const formData = new FormData();
                formData.append("schema_name", schema);
                formData.append("table_name", table);
                formData.append("columns", JSON.stringify(columnMappings));

                const response = await fetch(`/commit/${currentTableId}`, {
                    method: "POST",
                    body: formData
                });

                if (!response.ok) {
                    const error = await response.json();
                    throw new Error(error.detail || 'An error occurred');
                }

                const result = await response.json();
                document.getElementById('result').textContent = JSON.stringify(result, null, 2);
                document.getElementById('resultContainer').style.display = 'block';
                document.getElementById('flatFilePreview').style.display = 'none';

                // Reset current table ID
                currentTableId = null;

            } catch (error) {
                alert(`Error: ${error.message}`);
                console.error(error);
            }
        }
        </script>
    </body>
    </html>
    """

# API quản lý schema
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

@app.post("/schemas/{schema_name}")
async def create_schema(schema_name: str):
    try:
        if not schema_name.isidentifier():
            raise HTTPException(status_code=400, detail="Invalid schema name")
        schemas = [row["namespace"] for row in spark.sql("SHOW DATABASES").collect()]
        if schema_name in schemas:
            raise HTTPException(status_code=400, detail=f"Schema iceberg.{schema_name} already exists")
        spark.sql(f"CREATE DATABASE iceberg.{schema_name}")
        logging.info(f"Created schema: iceberg.{schema_name}")
        return {"message": f"Schema iceberg.{schema_name} created successfully"}
    except Exception as e:
        logging.error(f"Error creating schema: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error creating schema: {str(e)}")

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

# API quản lý table
@app.get("/tables/{schema_name}")
async def list_tables(schema_name: str):
    try:
        validate_schema_exists(schema_name)
        tables = spark.sql(f"SHOW TABLES IN iceberg.{schema_name}").collect()
        result = [row["name"] if "name" in row.asDict() else row["tableName"] for row in tables]
        logging.info(f"Tables in {schema_name}: {result}")
        return {"tables": result}
    except Exception as e:
        logging.error(f"Error listing tables: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error listing tables: {str(e)}")

@app.post("/preview")
async def preview_file(
    file: UploadFile = File(...),
    schema_name: Optional[str] = Form(None),
    table_name: Optional[str] = Form(None)
):
    try:
        file_suffix = os.path.splitext(file.filename)[-1].lower()
        if not file_suffix:
            raise HTTPException(status_code=400, detail="Invalid file name")

        with temp_file(file.filename) as temp_path:
            with open(temp_path, "wb") as f:
                f.write(await file.read())

            # Kiểm tra file rỗng
            if os.path.getsize(temp_path) == 0:
                raise HTTPException(status_code=400, detail="File is empty")

            default_schema = os.path.splitext(os.path.basename(file.filename))[0].lower().replace(" ", "_")
            is_excel = file_suffix in ['.xlsx', '.xls']

            if is_excel:
                final_schema = schema_name if schema_name else default_schema
                xls = pd.ExcelFile(temp_path)
                sheet_names = xls.sheet_names

                if not sheet_names:
                    raise HTTPException(status_code=400, detail="Excel file has no sheets")

                results = []
                for sheet_name in sheet_names:
                    pd_df = pd.read_excel(temp_path, sheet_name=sheet_name)
                    if pd_df.empty:
                        continue  # Bỏ qua sheet rỗng
                    spark_df = spark.createDataFrame(pd_df)
                    schema_info = [{"name": f.name, "type": f.dataType.simpleString()} for f in spark_df.schema.fields]
                    sample_data = spark_df.limit(15).collect()
                    sample_rows = [{field.name: str(row[field.name]) for field in spark_df.schema.fields} for row in sample_data]
                    table_id = str(uuid.uuid4())

                    preview_tables[table_id] = {
                        "schema": final_schema,
                        "table_name": sheet_name.lower().replace(" ", "_"),
                        "file_path": temp_path,
                        "sheet_name": sheet_name,
                        "is_excel": True,
                        "columns": schema_info,
                        "format": "excel"
                    }

                    results.append({
                        "table_id": table_id,
                        "schema": final_schema,
                        "table_name": sheet_name.lower().replace(" ", "_"),
                        "sheet_name": sheet_name,
                        "columns": schema_info,
                        "sample": sample_rows
                    })

                return {
                    "file_type": "excel",
                    "schema_name": final_schema,
                    "sheets": results
                }

            else:
                final_schema = schema_name if schema_name else default_schema
                final_table = table_name if table_name else default_schema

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

                if detected_format == "csv":
                    df = spark.read.option("header", "true").option("inferSchema", "true").csv(f"file://{temp_path}")
                elif detected_format == "json":
                    df = spark.read.option("multiLine", "true").json(f"file://{temp_path}")
                else:
                    df = getattr(spark.read, detected_format)(f"file://{temp_path}")

                schema_info = [{"name": f.name, "type": f.dataType.simpleString()} for f in df.schema.fields]
                sample_data = df.limit(15).collect()
                sample_rows = [{field.name: str(row[field.name]) for field in df.schema.fields} for row in sample_data]

                table_id = str(uuid.uuid4())
                preview_tables[table_id] = {
                    "schema": final_schema,
                    "table_name": final_table,
                    "file_path": temp_path,
                    "format": detected_format,
                    "is_excel": False,
                    "columns": schema_info
                }

                return {
                    "file_type": "flat",
                    "table_id": table_id,
                    "schema": final_schema,
                    "table_name": final_table,
                    "columns": schema_info,
                    "sample": sample_rows
                }

    except Exception as e:
        logging.error(f"Error previewing file: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error previewing file: {str(e)}")

@app.post("/commit/{table_id}")
async def commit_table(
    table_id: str,
    schema_name: Optional[str] = Form(None),
    table_name: Optional[str] = Form(None),
    columns: Optional[str] = Form(None)
):
    try:
        preview = preview_tables.get(table_id)
        if not preview:
            raise HTTPException(status_code=404, detail="Preview session not found")

        final_schema = schema_name if schema_name else preview["schema"]
        final_table = table_name if table_name else preview["table_name"]
        columns_mapping = json.loads(columns) if columns else {}

        # Kiểm tra schema và table name hợp lệ
        if not final_schema.isidentifier() or not final_table.isidentifier():
            raise HTTPException(status_code=400, detail="Invalid schema or table name")

        spark.sql(f"CREATE DATABASE IF NOT EXISTS iceberg.{final_schema}")

        with temp_file(os.path.basename(preview["file_path"])) as temp_path:
            shutil.copy(preview["file_path"], temp_path)

            if preview.get("is_excel", False):
                pd_df = pd.read_excel(temp_path, sheet_name=preview["sheet_name"])
                df = spark.createDataFrame(pd_df)
            else:
                fmt = preview["format"]
                if fmt == "csv":
                    df = spark.read.option("header", "true").option("inferSchema", "true").option("encoding", "utf-8").csv(f"file://{temp_path}")
                elif fmt == "json":
                    df = spark.read.option("multiLine", "true").json(f"file://{temp_path}")
                else:
                    df = getattr(spark.read, fmt)(f"file://{temp_path}")

            if columns_mapping:
                renamed_df = df.selectExpr([f"`{k}` as `{v}`" if k != v else f"`{k}`" for k, v in columns_mapping.items()])
            else:
                renamed_df = df

            full_table = f"iceberg.{final_schema}.{final_table}"
            renamed_df.writeTo(full_table).createOrReplace()

        del preview_tables[table_id]
        return {"message": f"Committed table {full_table}"}

    except Exception as e:
        logging.error(f"Error committing table: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error committing table: {str(e)}")

@app.post("/commit_all_sheets")
async def commit_all_sheets(schema_name: Optional[str] = Form(None)):
    try:
        if not preview_tables:
            raise HTTPException(status_code=404, detail="No preview sessions found")

        files = {}
        for table_id, preview in preview_tables.items():
            if preview.get("is_excel", False):
                file_path = preview["file_path"]
                if file_path not in files:
                    files[file_path] = []
                files[file_path].append(table_id)

        if not files:
            raise HTTPException(status_code=400, detail="No Excel files found in preview sessions")

        results = []
        for file_path, table_ids in files.items():
            with temp_file(os.path.basename(file_path)) as temp_path:
                shutil.copy(file_path, temp_path)
                for table_id in table_ids:
                    preview = preview_tables[table_id]
                    final_schema = schema_name if schema_name else preview["schema"]
                    table_name = preview["table_name"]
                    sheet_name = preview["sheet_name"]

                    if not final_schema.isidentifier() or not table_name.isidentifier():
                        continue  # Bỏ qua nếu tên không hợp lệ

                    pd_df = pd.read_excel(temp_path, sheet_name=sheet_name)
                    if pd_df.empty:
                        continue

                    df = spark.createDataFrame(pd_df)
                    spark.sql(f"CREATE DATABASE IF NOT EXISTS iceberg.{final_schema}")
                    full_table = f"iceberg.{final_schema}.{table_name}"
                    df.writeTo(full_table).createOrReplace()

                    results.append({"table": full_table, "status": "success"})
                    del preview_tables[table_id]

        return {"message": f"Committed {len(results)} tables", "details": results}

    except Exception as e:
        logging.error(f"Error committing all sheets: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Error committing all sheets: {str(e)}")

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
        if not view_name or not view_name.isidentifier():
            raise HTTPException(status_code=400, detail="Invalid view_name")

        validate_table_exists(schema_name, source_table)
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

if __name__ == "__main__":
    nest_asyncio.apply()
    uvicorn.run(app, host="0.0.0.0", port=8000)

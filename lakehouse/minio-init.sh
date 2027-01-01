#!/bin/sh
# Start MinIO in the background
minio server /data --console-address ":9001" &

# Wait for MinIO to start up
sleep 10

# Configure the MinIO client
mc alias set local http://localhost:9000 minioadmin minioadmin123

# Create buckets if they don't exist
mc mb --ignore-existing local/demo-finacial
mc mb --ignore-existing local/demo-lakekeeper
mc mb --ignore-existing local/demo-yarn-client
mc mb --ignore-existing local/iceberg-bucket
mc mb --ignore-existing local/mlflow-bucket
mc mb --ignore-existing local/ocr
mc mb --ignore-existing local/spark-bucket
mc mb --ignore-existing local/spark-eventlogs
mc mb --ignore-existing local/spark-staging
mc mb --ignore-existing local/starrocks-bucket
mc mb --ignore-existing local/tmp
mc mb --ignore-existing local/transfer

# Set public read-write policy
mc policy set readwrite local/demo-finacial
mc policy set readwrite local/demo-lakekeeper
mc policy set readwrite local/demo-yarn-client
mc policy set readwrite local/iceberg-bucket
mc policy set readwrite local/mlflow-bucket
mc policy set readwrite local/ocr
mc policy set readwrite local/spark-bucket
mc policy set readwrite local/spark-eventlogs
mc policy set readwrite local/spark-staging
mc policy set readwrite local/starrocks-bucket
mc policy set readwrite local/tmp
mc policy set readwrite local/transfer

# Create extra directory structure for Iceberg
mc mb --ignore-existing local/iceberg-bucket/warehouse
mc mb --ignore-existing local/iceberg-bucket/warehouse/test_table

# Keep container running
wait

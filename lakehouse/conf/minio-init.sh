#!/bin/sh
set -e

# Wait for MinIO to start
sleep 5

# Install mc (MinIO client)
apk add --no-cache curl
curl https://dl.min.io/client/mc/release/linux-amd64/mc --create-dirs -o /usr/bin/mc
chmod +x /usr/bin/mc

# Configure MinIO alias
mc alias set myminio http://localhost:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD

# Create buckets
mc mb myminio/iceberg-bucket
mc mb myminio/starrocks-bucket

# Start MinIO server
exec /usr/bin/minio server /data --console-address ":9001"

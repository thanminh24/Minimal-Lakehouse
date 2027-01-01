FROM python:3.11-slim

# Minimal deps for tracking server + Postgres + S3/MinIO
RUN pip install --no-cache-dir \
    mlflow \
    psycopg2-binary \
    boto3 \
 && useradd -m app

USER app
WORKDIR /home/app
EXPOSE 5000

FROM python:3.9-slim

# Install necessary build tools and libraries
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    libsasl2-dev \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# Install Airflow with a pinned pendulum version
RUN pip install \
    apache-airflow==3.0.0 \
    "pendulum>=3.0.0,<4.0" \
    "SQLAlchemy>=1.4.49,<2.0"

# Install provider packages (if needed)
RUN pip install \
    apache-airflow-providers-apache-hive>=9.0.0  \
    apache-airflow-providers-trino>=6.0.0 \
    apache-airflow-providers-apache-kafka>=2.0.0 \
    apache-airflow-providers-amazon>=10.0.0 \
    psycopg2-binary \
    Flask-Session==0.5.0 \
    pandas \
    connexion==2.14.2 \
    asyncpg \
    apache-airflow[flask_appbuilder]

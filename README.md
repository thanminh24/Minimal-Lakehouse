# Minimal Lakehouse

A small data lakehouse that runs on one computer with Docker. Files live in
MinIO, tables are Apache Iceberg, Lakekeeper keeps the list of tables, Trino
answers SQL, and MLflow tracks experiments.

```
 SQL ──> Trino (coordinator + worker) ──> Lakekeeper (table catalog)
                    │                          │
                    └──> MinIO (files)         └── Postgres ── MLflow
```

## Run

Needed: Docker with Compose v2, Make, and Maven.

```bash
make up      # downloads the Java libraries, then starts both parts
make ps      # what is running
make logs
make down
```

| Service | Address | Local login |
| --- | --- | --- |
| Lakekeeper | http://localhost:8181 | none |
| MinIO console | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| Trino | http://localhost:8089 | any name |
| MLflow | http://localhost:5000 | none |
| Postgres | localhost:5432 | `postgres` / `postgres` |

Try it:

```bash
docker run --rm --network datalake_net trinodb/trino:475 \
  trino --server http://trino-coordinator:8080 --execute 'SHOW CATALOGS'
```

If MLflow cannot reach its database, the Postgres volume is older than the
start script. Run that script once by hand:

```bash
docker compose -f lakekeeper/docker-compose/docker-compose.yaml exec -T db \
  psql -U postgres < lakekeeper/docker-compose/db-init/10-mlflow.sql
```

## Set your own values first

Every address, name and password that pointed at a real system is replaced.
`192.0.2.x` addresses are reserved for examples and lead nowhere. Look for
`change-me`, `192.0.2.`, `app_db` and `example.com`.

| What | Where |
| --- | --- |
| MinIO login and public address | `lakehouse/docker-compose.yaml` |
| Databases Trino may read | one file each in `lakehouse/conf/trino/catalog/` |
| Lakekeeper and MinIO address for Trino | `lakehouse/conf/trino/catalog/lakekeeper.properties` |
| Trino sign-in with OAuth2 | `lakehouse/conf/trino/config.properties` |
| Hive metastore database | `lakehouse/conf/hive-site.xml` |
| Source database and Kafka for the sample jobs | inside the files in `lakehouse/runfile/` |

Delete the catalog files you do not use. Trino loads every file in that folder.

## What is where

| Folder | Content |
| --- | --- |
| `lakehouse/conf/` | Settings for Trino, Spark, Hive and others |
| `lakehouse/runfile/` | Sample Spark jobs: Kafka changes to Iceberg, Hive to SQL Server |
| `lakehouse/opa-policies/` | Example access rules for Trino |
| `lakekeeper/docker-compose/` | Start files from the Lakekeeper project |

## Known limits

- This is a learning setup from October 2025. It was not started again when the
  repo was cleaned for publishing; only the Compose files were checked.
- Several files in `lakehouse/runfile/` are experiments, and `test_version*`
  are older tries of the same job.
- Passwords are simple local defaults. Change them before any other use.

## Credit

`lakekeeper/` comes from [Lakekeeper](https://github.com/lakekeeper/lakekeeper)
by Vakamo Inc., Apache License 2.0. Only its start files are kept here. They run
the published Lakekeeper image, and a script that creates the MLflow database
was added.

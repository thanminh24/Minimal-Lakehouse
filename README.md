# Minimal Lakehouse

A small data lakehouse that runs on one computer with Docker. Files live in MinIO, tables are Apache Iceberg, Lakekeeper keeps the list of tables, Trino answers SQL, and MLflow tracks experiments.

![Trino asks Lakekeeper for the tables and reads the files in MinIO; Postgres keeps the records](figures/overview.png)

## 1. Install

Needed: Docker with Compose v2, Make, and Maven.

```bash
git clone https://github.com/thanminh24/Minimal-Lakehouse.git
cd Minimal-Lakehouse
```

## 2. Settings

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
| Source database and Kafka for the sample jobs | inside the files in `lakehouse/jobs/` |

Delete the catalog files you do not use. Trino loads every file in that folder.

## 3. Run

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

## 4. Code layout

```text
lakehouse/conf/              settings for Trino, Spark, Hive and others
lakehouse/mlflow/            image for the experiment tracker
lakehouse/jobs/              sample Spark jobs, listed below
lakehouse/opa/               example access rules for Trino, not switched on
lakekeeper/docker-compose/   start files from the Lakekeeper project
```

| Job in `lakehouse/jobs/` | What it does |
| --- | --- |
| `cdc_to_iceberg.py` | Reads database changes from Kafka and writes them to Iceberg tables |
| `sql_console.py` | Web page that sends SQL to SQL Server or Trino |
| `upload_page.py` | Web page to preview a file and save it as a table |
| `upload_api.py` | Smaller upload service, used by the two scripts below |
| `upload_folder.py`, `delete_tables.py` | Load or remove a whole folder of CSV files |
| `iceberg_to_sqlserver.py` | Copies a few Iceberg tables to SQL Server |
| `connectors/` | Kafka Connect settings for the sources and the Hive sink |

## Known limits

- This is a learning setup from October 2025. It was not started again when the
  repo was cleaned for publishing; only the Compose files were checked.
- The sample jobs need a Hive metastore, Kafka and SQL Server of your own. The
  Compose files do not start them.
- Passwords are simple local defaults. Change them before any other use.

## Credit

`lakekeeper/` comes from [Lakekeeper](https://github.com/lakekeeper/lakekeeper)
by Vakamo Inc., Apache License 2.0. Only its start files are kept here. They run
the published Lakekeeper image, and a script that creates the MLflow database
was added.

## License

[MIT](LICENSE) for everything except `lakekeeper/`, which keeps its own license.

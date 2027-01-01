###!/bin/bash
##set -e
##
##psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
##    CREATE DATABASE marquez;
##    CREATE USER marquez WITH ENCRYPTED PASSWORD 'change-me-password';
##    GRANT ALL PRIVILEGES ON DATABASE marquez TO marquez;
##EOSQL
#!/bin/bash
set -e

function create_database() {
    local database=$1
    echo "  Creating database '$database'"
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
        CREATE DATABASE "$database";
        GRANT ALL PRIVILEGES ON DATABASE "$database" TO "$POSTGRES_USER";
EOSQL
}

if [ -n "$POSTGRES_MULTIPLE_DATABASES" ]; then
    echo "Multiple database creation requested: $POSTGRES_MULTIPLE_DATABASES"
    for db in $(echo $POSTGRES_MULTIPLE_DATABASES | tr ',' ' '); do
        if ! psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -lqt | cut -d \| -f 1 | grep -qw "$db"; then
            create_database "$db"
        else
            echo "  Database '$db' already exists, skipping."
        fi
    done
    echo "Multiple databases creation process finished."
fi
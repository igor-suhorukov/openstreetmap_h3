#!/bin/bash

set -e

# JDBC imports supply their data over the connection instead of mounting /input.
if [ ! -d /input ]; then
    return 0
fi

# Perform all actions as $POSTGRES_USER
export PGUSER="$POSTGRES_USER"
echo "init OSM database"
docker_process_sql -f /input/static/database_init.sql

echo "parallel OSM data loading"
#https://github.com/docker-library/postgres/blob/master/docker-entrypoint.sh

find /input/sql/ | grep "/.*sql$" | sort | PGHOST= PGHOSTADDR=  parallel psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --no-password --no-psqlrc  --dbname "osmworld" -f

echo "parallel OSM data finalization"

find /input/sql_finalize/ | grep "/.*sql$" | sort | PGHOST= PGHOSTADDR=  parallel psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --no-password --no-psqlrc  --dbname "osmworld" -f

echo "finish OSM database initialization"

docker_process_sql -f /input/static/database_after_init.sql


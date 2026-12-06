FROM postgis/postgis:19-3.7@sha256:094e684e5fb28521c4a476bb8507653ecfc03bcea54a696cd0d827f4cc08065a
RUN apt-get update \
    && apt-get install -y --no-install-recommends parallel postgresql-19-h3 \
    && rm -rf /var/lib/apt/lists/*

COPY docker-entrypoint-initdb.d /docker-entrypoint-initdb.d

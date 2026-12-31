FROM ghcr.io/igor-suhorukov/pg_vexec:v0.8.0-mobilitydb@sha256:fc1605f49323330c8e54635dcb38ccb65fda4ad45fbdb90c05955320be5354a2
RUN apt-get update \
    && apt-get install -y --no-install-recommends parallel postgresql-19-h3 \
    && rm -rf /var/lib/apt/lists/*

COPY docker-entrypoint-initdb.d /docker-entrypoint-initdb.d

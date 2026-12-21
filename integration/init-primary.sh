#!/bin/sh
set -eu

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
	CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'repl_password';
	CREATE TABLE IF NOT EXISTS sqlflux_probe (
		id BIGSERIAL PRIMARY KEY,
		payload TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);
EOSQL

cat >> "$PGDATA/pg_hba.conf" <<-'EOF'
	host replication replicator 0.0.0.0/0 scram-sha-256
	host all all 0.0.0.0/0 scram-sha-256
EOF

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -c "SELECT pg_reload_conf();"

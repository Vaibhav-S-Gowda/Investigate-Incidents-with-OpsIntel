#!/usr/bin/env bash
set -euo pipefail

psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --set=mcp_password="$MCP_DB_PASSWORD" <<'EOSQL'
CREATE USER opsintel_reader WITH PASSWORD :'mcp_password';
GRANT CONNECT ON DATABASE opsintel TO opsintel_reader;
GRANT USAGE ON SCHEMA public TO opsintel_reader;
GRANT SELECT ON events, incidents, investigations, action_proposals, dead_letters, audit_log TO opsintel_reader;
EOSQL
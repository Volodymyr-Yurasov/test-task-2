#!/usr/bin/env bash
# Creates one database + one owner role per service. Passwords come from Docker secrets.
# A role has no privileges on any other service's database (CONNECT revoked from PUBLIC).
set -euo pipefail

for svc in identity catalog orders payments notifications; do
  pw="$(tr -d '\r\n' < "/run/secrets/db_${svc}_password")"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
       -v svc="$svc" -v pw="$pw" <<'SQL'
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE', :'svc', :'pw') \gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'svc', :'svc') \gexec
SELECT format('REVOKE CONNECT ON DATABASE %I FROM PUBLIC', :'svc') \gexec
SQL
  # public schema revoke must run inside the service DB
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$svc" -v svc="$svc" <<'SQL'
REVOKE ALL ON SCHEMA public FROM PUBLIC;
SELECT format('GRANT ALL ON SCHEMA public TO %I', :'svc') \gexec
SQL
done

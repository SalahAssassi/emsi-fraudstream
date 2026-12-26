#!/bin/bash
# Rôles d'accès FraudStream (idempotent) : utilisateurs + politiques MinIO, rôle PostgreSQL de restitution.
# Mots de passe : variables d'environnement (valeurs de développement par défaut) — ne jamais les commiter.
set -euo pipefail
cd "$(dirname "$0")/.."
BI_PWD="${MINIO_BI_PASSWORD:-analyste-bi-dev-pwd}"
DS_PWD="${MINIO_DS_PASSWORD:-data-science-dev-pwd}"
ING_PWD="${MINIO_INGESTION_PASSWORD:-ingestion-dev-pwd}"
REST_PWD="${MINIO_RESTITUTION_PASSWORD:-restitution-dev-pwd}"
PG_RO_PWD="${PG_SUPERSET_RO_PASSWORD:-superset-lecture-dev-pwd}"
export MSYS_NO_PATHCONV=1

echo "== MinIO : politiques et utilisateurs"
for f in governance/minio/*.json; do docker cp "$f" fraudstream-minio-1:/tmp/ >/dev/null; done
docker exec -e BI_PWD="$BI_PWD" -e DS_PWD="$DS_PWD" -e ING_PWD="$ING_PWD" -e REST_PWD="$REST_PWD" fraudstream-minio-1 bash -c '
  mc alias set fs http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
  for p in bi-lecture data-science ingestion restitution; do mc admin policy create fs fraudstream-$p /tmp/$p.json >/dev/null; done
  mc admin user add fs analyste-bi "$BI_PWD"       >/dev/null; mc admin policy attach fs fraudstream-bi-lecture   --user analyste-bi    >/dev/null 2>&1 || true
  mc admin user add fs data-scientist "$DS_PWD"    >/dev/null; mc admin policy attach fs fraudstream-data-science --user data-scientist >/dev/null 2>&1 || true
  mc admin user add fs svc-ingestion "$ING_PWD"    >/dev/null; mc admin policy attach fs fraudstream-ingestion    --user svc-ingestion  >/dev/null 2>&1 || true
  mc admin user add fs restitution "$REST_PWD"     >/dev/null; mc admin policy attach fs fraudstream-restitution  --user restitution    >/dev/null 2>&1 || true
  mc admin user list fs'

echo "== PostgreSQL : rôle superset_lecture (SELECT seul sur la base analytics)"
docker exec -e PG_RO_PWD="$PG_RO_PWD" fraudstream-postgres-1 bash -c '
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d analytics -q <<SQL
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '"'"'superset_lecture'"'"') THEN
    CREATE ROLE superset_lecture LOGIN;
  END IF;
END \$\$;
ALTER ROLE superset_lecture PASSWORD '"'"'$PG_RO_PWD'"'"';
REVOKE CONNECT ON DATABASE bank, mlflow, airflow, superset FROM PUBLIC;
GRANT CONNECT ON DATABASE analytics TO superset_lecture;
GRANT USAGE ON SCHEMA public TO superset_lecture;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO superset_lecture;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO superset_lecture;
SQL
psql -U "$POSTGRES_USER" -d analytics -tc "SELECT rolname, rolsuper, rolcanlogin FROM pg_roles WHERE rolname = '"'"'superset_lecture'"'"'"'

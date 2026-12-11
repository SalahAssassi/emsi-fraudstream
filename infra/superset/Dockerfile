# Superset 4.1.2 + pilote PostgreSQL (absent de l'image officielle depuis la 4.1)
FROM apache/superset:4.1.2
USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.10
USER superset

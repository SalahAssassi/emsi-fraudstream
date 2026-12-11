"""Publication des tables Gold agrégées dans PostgreSQL (base `analytics`) pour Superset.

Delta Lake reste la SOURCE DE VÉRITÉ ; `analytics` n'est qu'une copie de restitution,
écrasée à chaque publication (aucune donnée personnelle : tables agrégées ou pseudonymisées).
Choix documenté (DECISIONS D36) : éviter un Spark Thrift Server (JVM permanente de plusieurs Go).

Les tables publiées sont petites (quelques milliers de lignes) : passage par pandas + psycopg2.
Usage : spark-submit src/fraudspark/publish_analytics.py
"""
import io
import os

import psycopg2
from pyspark.sql import functions as F

from fraudspark.common import path, spark_session, table_exists

TABLES = {
    # table analytics : (couche, table Delta, colonnes ou None = toutes, limite éventuelle)
    "kpi_daily": ("gold", "kpi_daily", None),
    "agg_categorie": ("gold", "agg_categorie", None),
    "agg_etat": ("gold", "agg_etat", None),
    "agg_heatmap": ("gold", "agg_heatmap", None),
    "cube_fraude": ("gold", "cube_fraude", None),
    "ml_metrics": ("gold", "ml_metrics", None),
    "fraud_alerts": ("gold", "fraud_alerts",
                     ["trans_num", "trans_ts", "cc_masked", "merchant_id", "category", "amt", "score",
                      "seuil", "motifs", "statut_carte", "plafond", "label_connu", "version_modele",
                      "mode", "alerte_creee_le"]),
    "quality_results": ("silver", "quality_results", None),
}
PG_TYPES = {"string": "TEXT", "int": "INTEGER", "bigint": "BIGINT", "double": "DOUBLE PRECISION",
            "float": "REAL", "boolean": "BOOLEAN", "date": "DATE", "timestamp": "TIMESTAMP",
            "timestamp_ntz": "TIMESTAMP"}


def pg_type(spark_type):
    if spark_type.startswith("decimal"):
        return "NUMERIC"
    return PG_TYPES.get(spark_type, "TEXT")


def main():
    spark = spark_session("fraudstream-publish-analytics")
    conn = psycopg2.connect(host="postgres", port=5432, dbname="analytics",
                            user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])
    with conn, conn.cursor() as cur:
        for name, (layer, table, cols) in TABLES.items():
            p = path(layer, table)
            if not table_exists(spark, p):
                print(f"[analytics] {name:<16} absente en Delta, ignorée")
                continue
            df = spark.read.format("delta").load(p)
            if cols:
                df = df.select(*cols)
            # tableaux -> texte lisible (ex. motifs d'alerte "score_ml, carte_bloquee")
            for f in df.schema.fields:
                if f.dataType.typeName() == "array":
                    df = df.withColumn(f.name, F.array_join(f.name, ", "))
            pdf = df.toPandas()
            ddl = ", ".join(f'"{f.name}" {pg_type(f.dataType.simpleString())}' for f in df.schema.fields)
            cur.execute(f'DROP TABLE IF EXISTS "{name}"')
            cur.execute(f'CREATE TABLE "{name}" ({ddl})')
            buf = io.StringIO()
            pdf.to_csv(buf, index=False, header=False, na_rep="\\N")
            buf.seek(0)
            cur.copy_expert(f'COPY "{name}" FROM STDIN WITH (FORMAT csv, NULL \'\\N\')', buf)
            print(f"[analytics] {name:<16} {len(pdf):>8,} lignes publiées")
    conn.close()


if __name__ == "__main__":
    main()

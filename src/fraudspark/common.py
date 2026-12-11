"""Utilitaires Spark communs : session, chemins du lakehouse, écriture Delta."""
import os

from pyspark.sql import SparkSession

LAKE = os.getenv("LAKE", "s3a://lakehouse")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
SUFFIX = os.getenv("FS_TABLE_SUFFIX", "")          # "_v2" lors du rejeu Kappa


def path(layer: str, table: str) -> str:
    """Chemin d'une table Delta : s3a://lakehouse/<couche>/<table><suffixe>."""
    return f"{LAKE}/{layer}/{table}{SUFFIX}"


def checkpoint(name: str) -> str:
    """Checkpoint de streaming (offsets Kafka déjà traités, état de dédup...)."""
    return f"{LAKE}/checkpoints/{name}{SUFFIX}"


def spark_session(app: str) -> SparkSession:
    spark = SparkSession.builder.appName(app).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def table_exists(spark, p: str) -> bool:
    from delta.tables import DeltaTable
    return DeltaTable.isDeltaTable(spark, p)


def write_metric(job: str, batch_id: int, payload: dict) -> None:
    """Écrit les métriques d'un micro-batch dans s3://lakehouse/metrics/<job>/ (JSON),
    lues par l'exportateur Prometheus (monitoring/exporter.py). Ne fait jamais échouer le job."""
    import json
    import time
    try:
        import boto3
        bucket, prefix = LAKE.replace("s3a://", "").split("/", 1) if "/" in LAKE.replace("s3a://", "") \
            else (LAKE.replace("s3a://", ""), "")
        key = f"{prefix + '/' if prefix else ''}metrics/{job}{SUFFIX}/batch_{int(batch_id):08d}.json"
        boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://minio:9000")).put_object(
            Bucket=bucket, Key=key,
            Body=json.dumps({"job": job, "batch_id": int(batch_id), "written_at": time.time(), **payload},
                            default=str).encode())
    except Exception as e:                      # les métriques ne doivent pas casser le pipeline
        print(f"[metrics] écriture impossible ({e})")


def trigger_kwargs(mode: str, interval: str = "15 seconds") -> dict:
    """once = traite tout ce qui est disponible puis s'arrête (batch/rejeu) ;
    continuous = micro-batch toutes les `interval` (temps réel)."""
    return {"availableNow": True} if mode == "once" else {"processingTime": interval}

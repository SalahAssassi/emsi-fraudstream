# 06 — Spark Structured Streaming et couche Bronze (Delta Lake)

## 1. En une phrase
Spark Structured Streaming lit en continu les topics Kafka et les recopie **tels quels** dans des tables Delta Lake « Bronze » sur MinIO, avec les métadonnées Kafka qui permettent l'audit et le rejeu.

## 2. Pourquoi ce choix
- **Spark Structured Streaming** : même API (DataFrame/SQL) pour le streaming et le batch → un seul code pour le temps réel et le retraitement, ce qui est exactement l'idée de Kappa. Alternatives écartées : **Flink** (excellent en streaming pur, mais MLlib/Delta/SQL batch moins intégrés, et une 2e techno à maîtriser) ; **Kafka Streams** (Java uniquement, pas de ML ni de lakehouse).
- **Delta Lake** plutôt que Parquet seul : transactions ACID (pas de fichiers à moitié écrits lus par un autre job), `MERGE` (dédup/upsert), `DELETE` + `VACUUM` (droit à l'effacement RGPD), historique des versions (*time travel*). Alternatives : Apache Iceberg / Hudi, équivalents, mais Delta est le mieux intégré à Spark.
- **Architecture médaillon** : Bronze (brut, rejouable), Silver (propre, conforme), Gold (métier). Chaque couche a un rôle clair et un niveau de qualité garanti.
- **Image Spark** : construite `FROM quay.io/jupyter/pyspark-notebook:spark-4.0.0` (déjà sur la machine) → Spark 4.0.0, Java 17, Python 3.13. Ajouts : JAR Kafka, Delta 4.0.0, hadoop-aws 3.4.1 + SDK AWS v2, et `great_expectations`, `mlflow-skinny` (`infra/spark/Dockerfile`).

## 3. Comment ça marche
Fichiers : `src/fraudspark/common.py`, `src/fraudspark/bronze.py`, `infra/spark/spark-defaults.conf`.

```python
raw = (spark.readStream.format("kafka")
       .option("subscribe", "transactions")          # ou subscribePattern "cdc\.public\..*"
       .option("startingOffsets", "earliest")        # 1er démarrage : tout le journal
       .option("maxOffsetsPerTrigger", 200_000)      # micro-batchs de taille bornée (RAM)
       .load())
bronze = raw.select(key, value (JSON brut), topic→kafka_topic, partition→kafka_partition,
                    offset→kafka_offset, timestamp→kafka_timestamp,
                    current_timestamp()→ingested_at, lit("generateur")→source)
bronze.writeStream.format("delta")
      .option("checkpointLocation", "s3a://lakehouse/checkpoints/bronze_transactions")
      .partitionBy("ingest_date")
      .trigger(availableNow=True)   # --trigger once : rattrape puis s'arrête
      # ou processingTime="15 seconds"  (--trigger continuous : temps réel)
```
**Le checkpoint** stocke les offsets Kafka déjà écrits : en cas d'arrêt, le job reprend exactement où il s'était arrêté (garantie *exactly-once* avec Delta). Pour le rejeu Kappa, il suffit d'un **nouveau checkpoint** (`FS_TABLE_SUFFIX=_v2`) : Spark repart de `earliest`.

Configuration S3A : endpoint `http://minio:9000`, `path.style.access=true` (MinIO), identifiants lus dans les variables d'environnement `AWS_ACCESS_KEY_ID/SECRET` (fournies par le compose, jamais dans le code).

## 4. Ce que nous avons testé
Preuve `docs/preuves/11_bronze_silver_ge.txt` :
- `bronze.transactions` = **1 853 775** lignes = exactement l'offset de fin Kafka (1 852 394 rejouées + 1 200 synthétiques + 131 anomalies/doublons + 50 doublons historiques) ;
- `bronze.cdc` = **2 058** (1 057 `cdc.public.cartes` + 1 001 `cdc.public.clients`), `bronze.merchants` = **693** ;
- 3 partitions Kafka présentes, offsets 0 → 653 256 ;
- 1er chargement complet : 1 min 21 s ; 2e exécution incrémentale : seules les 181 nouvelles lignes sont lues (checkpoint).

## 5. Explication orale (30-60 s)
« Spark Structured Streaming lit Kafka en continu, par micro-batchs. La couche Bronze est une copie fidèle du journal : on ne touche pas au message, on ajoute juste d'où il vient — topic, partition, offset, horodatages. Les tables sont au format Delta Lake, stockées dans MinIO, ce qui nous donne des transactions ACID et l'historique des versions. Grâce au checkpoint, si Spark s'arrête, il reprend exactement au bon offset, sans perte ni doublon. Et le même code sert au temps réel et au rattrapage : seul le déclencheur change. »

## 6. Questions possibles
1. **Pourquoi garder le message brut en Bronze ?** — Pour pouvoir tout retraiter si la logique Silver change ou contient un bug, et pour l'audit (on prouve ce qui a été reçu).
2. **À quoi sert le checkpoint ?** — Il mémorise les offsets traités et l'état ; il garantit la reprise exacte après panne.
3. **`availableNow` vs `processingTime` ?** — `availableNow` traite tout ce qui est disponible puis s'arrête (batch, Airflow, rejeu) ; `processingTime` lance un micro-batch toutes les N secondes (temps réel).
4. **Pourquoi `maxOffsetsPerTrigger` ?** — Pour borner la taille d'un micro-batch et donc la RAM, surtout lors du premier chargement de 1,85 M messages.
5. **Pourquoi Delta et pas du Parquet simple ?** — Parquet n'a pas de transactions : un lecteur peut voir des fichiers incomplets, et on ne peut ni faire de MERGE ni supprimer proprement une personne (RGPD).

## 7. Pièges rencontrés
- Image : les JAR sont listés **explicitement** (pas de résolution Maven transitive) pour ne pas mélanger des versions avec celles de Spark. Spark 4 = Scala 2.13 → JAR `_2.13`, Hadoop 3.4.1 → SDK AWS **v2** (`bundle-2.24.6`).
- Logs Spark très verbeux → `log4j2.properties` au niveau WARN.
- Avertissement `S3ABlockOutputStream ... Syncable API` : sans conséquence (S3 ne supporte pas `hsync`).
- Disque : la construction de l'image a fait grossir le disque virtuel de Docker (voir `BLOCAGES.md`).

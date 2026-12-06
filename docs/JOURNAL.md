# Journal de bord — FraudStream

## Avant le 6 décembre — Initialisation
- Kafka 3.8.0 en mode KRaft (profil `core`), double listener INTERNAL/EXTERNAL. **Testé** (commit `4634c3e`).
- PostgreSQL 16 (`wal_level=logical`, port 5436), tables `clients` et `cartes` (commit `fedf1c7`).

## 6 décembre — Phase 1 : PostgreSQL + Kafka Connect / Debezium — **Testé**

### Ce qui a été fait
1. Constat : `.gitignore` vide → rempli (`.env`, `data/raw/`, caches…). Aucun secret n'avait été commité (`git ls-files` vérifié).
2. Vérification de la connexion PostgreSQL par le réseau Docker → OK, pas de recréation du volume. Preuve : `preuves/01_postgres_connexion.txt`.
3. Ajout des services `connect` (Debezium 2.7) et `kafka-ui` au profil `core`.
4. Connecteur `pg-bank-cdc` (`infra/debezium/postgres-connector.json`), enregistré par `scripts/register_connector.sh`.
5. `REPLICA IDENTITY FULL` sur les deux tables.
6. Test d'acceptation : INSERT + UPDATE sur `cartes` → événements `c` et `u` dans `cdc.public.cartes`. Preuve : `preuves/02_debezium_update_cartes.txt`.
7. Mesure RAM du profil `core` (~1 Go réel). Preuve : `preuves/03_docker_stats_core.txt`.

### Commandes clés
```bash
docker compose --profile core up -d
bash scripts/register_connector.sh
curl -s http://localhost:8083/connectors/pg-bank-cdc/status
MSYS_NO_PATHCONV=1 docker exec -e KAFKA_HEAP_OPTS="-Xmx128m" fraudstream-kafka-1 \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic cdc.public.cartes --from-beginning --timeout-ms 10000
```

### Erreurs et solutions
| Problème | Solution |
|---|---|
| Git Bash transforme `/opt/kafka/...` en chemin Windows | `MSYS_NO_PATHCONV=1` devant `docker exec` / `docker run` |
| Logs `NOT_COORDINATOR` au démarrage de Connect | Normal, transitoire (élection du coordinateur de groupe) |

### Résumé de reprise (fin phase 1)
- Profil `core` opérationnel ; base `bank` vide. Suite : phase 2.

### Quiz de révision (6 déc.)
1. Pourquoi Debezium a-t-il besoin de `wal_level=logical` ?
2. Que contiennent les champs `before`, `after` et `op` d'un message Debezium ? Que vaut `op` pour un UPDATE ?
3. Pourquoi le mot de passe n'apparaît-il pas dans `postgres-connector.json` ? Par quel mécanisme est-il injecté ?
4. Sans `REPLICA IDENTITY FULL`, que verrait-on dans `before` pour un UPDATE ?
5. Si Kafka Connect s'arrête une heure puis redémarre, perd-on les modifications faites entre-temps ? Pourquoi ?

<details><summary>Réponses</summary>

1. Pour que le WAL contienne assez d'informations pour décoder chaque ligne modifiée (décodage logique via `pgoutput`).
2. État avant, état après, type d'opération (`c`, `u`, `d`, `r`) ; `u` pour un UPDATE.
3. Il est remplacé par `${env:POSTGRES_PASSWORD}`, résolu par l'`EnvVarConfigProvider` du worker Connect à partir de la variable d'environnement venue de `.env`.
4. `null` (ou seulement la clé primaire) : PostgreSQL n'écrit pas l'ancienne ligne dans le WAL.
5. Non : l'offset (LSN) est stocké dans `_connect_offsets` et le slot de réplication retient le WAL non lu.
</details>

## Phase 2 (prévue le 7 déc., réalisée le 6 déc. au soir) : MinIO + seed + sources — **Testé**

### Ce qui a été fait
1. Environnement Python `.venv` (3.11) + `requirements.txt`.
2. MinIO : images officielles indisponibles → `bitnamilegacy/minio:2025.4.22` ; bucket `lakehouse` créé automatiquement. Preuve `07_minio_bucket.txt`.
3. `scripts/create_topics.sh` : `transactions` (rétention infinie), `ref.merchants` (compacté), `fraud.alerts`.
4. Profil du dataset (`profile_dataset.py`) → preuve 04.
5. `seed_bank.py` : 999 clients et 999 cartes réels (1 carte par client dans ce dataset).
6. `publish_merchants.py` : 693 commerçants dans `ref.merchants`.
7. `transaction_generator.py` (replay / synthetic / both) : rejeu complet 1 852 394 messages en 59 s. Preuve 05.
8. `cdc_simulator.py` : UPDATE plafond / blocage / déblocage / déménagement.
9. **Correction importante** : Kafka n'avait pas de volume → ajout de `kafka_data`, conteneur recréé, données rejouées, persistance prouvée. Preuve 09.
10. Test d'acceptation flux continu : preuve 06. RAM du profil core : ~1,4 Go (preuve 08).

### Commandes clés
```bash
docker compose --profile core up -d
bash scripts/register_connector.sh && bash scripts/create_topics.sh
.venv/Scripts/python src/sources/seed_bank.py
.venv/Scripts/python src/sources/publish_merchants.py
.venv/Scripts/python src/sources/transaction_generator.py --mode replay          # ~1 min
.venv/Scripts/python src/sources/transaction_generator.py --mode synthetic --rate 20
.venv/Scripts/python src/sources/cdc_simulator.py --count 0 --interval 2
bash scripts/kafka_offsets.sh
```

### Erreurs et solutions
| Problème | Solution |
|---|---|
| `minio/minio` : *pull access denied* ; quay.io : 401 | `bitnamilegacy/minio:2025.4.22` (D10) |
| Journaux Kafka dans la couche éphémère du conteneur | Volume `kafka_data` (D12) |
| Synthétiques 2026 avant l'historique 2019 dans le topic de test | Topic recréé, rejeu chronologique d'abord (D14) |
| Consommateur bloqué : offset absent de la partition 0 (topics CDC à 3 partitions) | Lire la bonne partition, toujours mettre `--timeout-ms` |
| Accents illisibles dans la console | `PYTHONIOENCODING=utf-8` |

### Résumé de reprise (fin phase 2)
- **État :** Kafka contient tout l'historique (1 852 394 transactions + 1 200 synthétiques), le snapshot CDC (999 clients, 999 cartes) et les UPDATE simulés, ainsi que 693 commerçants. MinIO est prêt (bucket `lakehouse` vide). Profil `core` démarré.
- **Prochaine action (phase 3) :** image Spark (PySpark + Delta + hadoop-aws + Great Expectations), profil `spark` ; jobs streaming Bronze (transactions, CDC, commerçants), puis Silver (typage, dédup `trans_num` via MERGE + watermark 10 min, pseudonymisation, GE + quarantaine).

### Quiz de révision (phase 2)
1. Pourquoi le topic `transactions` a-t-il une rétention infinie, et quel rapport avec Kappa ?
2. Pourquoi le volume `kafka_data` était-il indispensable ?
3. Que se passe-t-il si on oublie `producer.flush()` ?
4. Pourquoi les messages sont-ils entièrement en texte dans Bronze ?
5. Qu'est-ce qu'un topic compacté et pourquoi l'utiliser pour `ref.merchants` ?

<details><summary>Réponses</summary>

1. En Kappa, le retraitement se fait en relisant le journal depuis `earliest` : il faut donc conserver tout l'historique.
2. Sans volume, les journaux étaient dans la couche du conteneur : `docker compose down` effaçait tout l'historique.
3. Les messages encore dans le tampon mémoire du producteur sont perdus à la sortie du programme.
4. Bronze conserve la donnée telle que reçue ; le typage et la validation (avec rejet en quarantaine) sont le rôle de Silver. On évite aussi la perte des zéros ou l'arrondi de `cc_num` et `zip`.
5. Kafka ne garde que le dernier message de chaque clé : le topic se comporte comme une table de référence (une fiche par commerçant) tout en restant dans le flux.
</details>

## Phase 3 (prévue le 8 déc., réalisée le 6 déc. au soir) : Spark, Bronze, Silver, Great Expectations — **Testé**

### Ce qui a été fait
1. Image `fraudstream-spark:1.0` (`infra/spark/Dockerfile`) : base pyspark-notebook Spark 4.0.0 déjà présente + JAR Kafka/Delta/S3A + GE 1.11.3 + mlflow-skinny. Service `spark` (profil `spark`, 4 Go).
2. `src/fraudspark/bronze.py` : 3 flux Kafka → Delta (transactions, cdc, merchants) avec métadonnées Kafka.
3. `src/fraudspark/quality.py` : 13 règles (GE + quarantaine) ; `silver.py` : typage, dédup (watermark + MERGE), pseudonymisation, CDC → état courant (MERGE upsert/delete).
4. Mode `--mode anomalies` du générateur (preuve 10).
5. Test d'acceptation : preuve 11 (volumes, 0 doublon, 0 colonne PII, 91 lignes en quarantaine, rapport GE par batch).
6. RAM / taille du lakehouse : preuve 12 ; MinIO passé à 768 Mo.

### Commandes clés
```bash
docker compose --profile core --profile spark up -d
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit src/fraudspark/bronze.py --trigger once
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit src/fraudspark/silver.py --trigger once
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit src/fraudspark/inspect_silver.py
```

### Erreurs et solutions
| Problème | Solution |
|---|---|
| `AssertionError` : colonnes Spark créées à l'import | Règles en expressions SQL texte |
| `CAST_INVALID_INPUT 'douze'` (mode ANSI Spark 4) | `try_cast`, `try_to_timestamp` ; reprise automatique au batch 3 grâce au checkpoint |
| GE 1.5 incompatible Python 3.13 | GE 1.11.3 |
| MinIO à 90 % de sa RAM | `mem_limit: 768m` |
| **Disque C: à 6,9 Go** | Voir `BLOCAGES.md` B01 — action de l'équipe |

### Résumé de reprise
- **État :** Bronze (1 853 775 / 2 058 / 693) et Silver (1 853 614 transactions, 91 en quarantaine, 65 résultats GE, 999 cartes, 999 clients, 693 commerçants) dans `s3a://lakehouse`. Profils `core` + `spark` démarrés.
- **Prochaine action (phase 4) :** Gold (étoile, `GROUP BY CUBE`, `kpi_daily`), features sans fuite, entraînement LR/RF/GBT, MLflow (serveur lancé depuis notre image Spark pour économiser le disque), scoring → `gold.fraud_alerts` + topic `fraud.alerts`.

### Quiz de révision (phase 3)
1. Que contient une ligne Bronze en plus du message, et à quoi sert chaque métadonnée ?
2. Pourquoi le watermark porte-t-il sur `kafka_timestamp` et non sur l'heure de la transaction ?
3. Citez 4 transformations de pseudonymisation appliquées en Silver.
4. Pourquoi le job Silver a-t-il pu reprendre au batch 3 sans dupliquer les batchs 0 à 2 ?
5. Pourquoi 91 lignes en quarantaine mais plus de 91 motifs de rejet comptés ?

<details><summary>Réponses</summary>

1. Topic, partition, offset (lignée et rejeu précis), horodatage Kafka, `ingested_at` (date d'ingestion), `source` (générateur, debezium, référentiel).
2. Lors du rejeu historique, les partitions avancent en parallèle et se décalent de plusieurs heures de temps métier : un watermark de 10 min sur l'heure d'événement jetterait des transactions valides. L'heure d'arrivée est monotone ; en temps réel les deux coïncident.
3. SHA-256 salé de `cc_num`, PAN masqué 6+4, suppression nom/prénom/rue/métier, `dob` → `age_band`, coordonnées arrondies à 2 décimales, `zip` → `zip3`.
4. Le checkpoint mémorise les batchs validés ; le MERGE insert-only et les écritures `txnAppId/txnVersion` rendent un batch rejoué sans effet.
5. Une ligne peut violer plusieurs règles (ex. le JSON illisible viole presque toutes les règles ; « douze » donne `montant_absent` et `montant_hors_bornes`).
</details>

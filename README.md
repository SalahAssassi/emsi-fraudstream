# FraudStream — Détection de fraude bancaire en temps réel

Plateforme décisionnelle Big Data (projet EMSI « Processus Décisionnel Big Data », 5IIR).
Architecture **Kappa** : Kafka → Spark Structured Streaming → Delta Lake (Bronze / Silver / Gold) sur MinIO.

> Projet en construction — voir `docs/JOURNAL.md` pour l'état d'avancement.

## Prérequis
- Docker Desktop (WSL2), ~12 Go de RAM alloués (`.wslconfig`).
- Git Bash (les scripts sont en bash), Python 3.10+.
- Dataset Kaggle `kartik2112/fraud-detection` : placer `fraudTrain.csv` et `fraudTest.csv` dans `data/raw/` (non versionnés).

## Configuration
```bash
cp .env.example .env      # puis choisir un vrai mot de passe dans .env
```
`.env` n'est **jamais** commité (voir `.gitignore`).

## Lancement (par profil)
| Profil | Services | Statut |
|---|---|---|
| `core` | Kafka (KRaft), PostgreSQL, Kafka Connect/Debezium, Kafka UI, MinIO | ✅ testé |
| `spark` | Spark 4.0 + Delta 4.0 (jobs Bronze/Silver/Gold/ML) | ✅ testé |
| `mlops`, `viz`, `gov` | à venir | — |

```bash
# 1. Environnement Python (une seule fois)
py -3.11 -m venv .venv && .venv/Scripts/python -m pip install -r requirements.txt

# 2. Infrastructure de base
docker compose --profile core up -d
bash scripts/register_connector.sh          # connecteur CDC Debezium
bash scripts/create_topics.sh               # topics transactions, ref.merchants, fraud.alerts

# 3. Données sources
export PYTHONIOENCODING=utf-8
.venv/Scripts/python src/sources/seed_bank.py                              # 999 clients/cartes
.venv/Scripts/python src/sources/publish_merchants.py                      # 693 commerçants
.venv/Scripts/python src/sources/transaction_generator.py --mode replay    # 1,85 M transactions (~1 min)
.venv/Scripts/python src/sources/transaction_generator.py --mode synthetic --rate 20   # flux continu
.venv/Scripts/python src/sources/cdc_simulator.py --count 0 --interval 2              # UPDATE continus
bash scripts/kafka_offsets.sh                                              # compteurs par topic
```
```bash
# 4. Lakehouse (Spark)
docker compose --profile core --profile spark up -d
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit src/fraudspark/bronze.py --trigger once
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit src/fraudspark/silver.py --trigger once
# (--trigger continuous pour le temps réel)
```
Interfaces : Spark UI http://localhost:4040 (pendant un job) · Kafka UI http://localhost:8080 · API Kafka Connect http://localhost:8083 · Console MinIO http://localhost:9001

Arrêt : `docker compose --profile core stop` (ou `down` ; `down -v` supprime aussi les données).

## Documentation
- `docs/explications/` : une fiche par composant (rôle, choix, fonctionnement, questions).
- `docs/preuves/` : sorties brutes des tests.
- `docs/DECISIONS.md`, `docs/JOURNAL.md`, `docs/BLOCAGES.md`.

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
| `mlops` | MLflow (serveur + registre), Airflow 2.10 (LocalExecutor) | ✅ testé |
| `viz` | Superset 4.1, Prometheus 3.1, Grafana 11.4, exportateur de métriques, Streamlit | ✅ testé (preuves 23-24, 28) |
| `gov` | non utilisé : catalogue « as code » à la place d'OpenMetadata (D38) | — |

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
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit src/fraudspark/gold.py
# (--trigger continuous pour le temps réel)
```
```bash
# 5. Machine learning et orchestration
docker compose --profile core --profile spark --profile mlops up -d
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit src/fraudspark/features.py
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit --driver-memory 3g src/fraudspark/train.py --models lr,rf,gbt --promote if-better
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit --driver-memory 3g src/fraudspark/score.py --mode batch --source fraudTest
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit --driver-memory 3g src/fraudspark/score.py --mode stream   # temps réel
# ou tout enchaîner : DAG fraudstream_daily dans Airflow (http://localhost:8081, compte admin / AIRFLOW_ADMIN_PASSWORD)
```
```bash
# 6. Restitution et supervision (arrêter d'abord ce qui ne sert pas : budget RAM)
docker compose --profile core --profile spark --profile viz up -d   # sans mlops : Airflow/MLflow arrêtés
bash scripts/setup_roles.sh                                                          # rôles MinIO + PostgreSQL
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit src/fraudspark/publish_analytics.py
docker exec fraudstream-superset-1 python /app/setup_dashboards.py                 # tableau de bord Superset

# 7. Gouvernance
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit src/fraudspark/build_catalogue.py      # -> governance/catalogue/catalogue.md
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit src/fraudspark/erase_client.py --client-id N   # simulation (ajouter --execute)
```
```bash
# 8. Test de bout en bout (8 étapes : services, envoi, Bronze, Silver, scoring, Delta + Kafka, qualité, catalogue, accès)
bash scripts/test_bout_en_bout.sh [client_id]
```
Interfaces : Spark UI http://localhost:4040 (pendant un job) · Kafka UI http://localhost:8080 · API Kafka Connect http://localhost:8083 · Console MinIO http://localhost:9001 · MLflow http://localhost:5000 · Airflow http://localhost:8081 · Superset http://localhost:8088 · Grafana http://localhost:3000 · Prometheus http://localhost:9090 · Streamlit http://localhost:8501

Arrêt : `docker compose --profile core stop` (ou `down` ; `down -v` supprime aussi les données).

## Interface Streamlit
Application de présentation en 7 pages : Accueil, Pilotage, Cube d'analyse, Alertes, Modèle ML, Flux temps réel, Gouvernance.

**Prérequis :** tables Gold calculées (étapes 4 et 5) et compte MinIO `restitution`, créé par `bash scripts/setup_roles.sh`.

| Profil ou service | Nécessaire pour |
|---|---|
| `core` | toutes les pages |
| `mlflow` (profil `mlops`) | version en production sur la page Modèle ML (sinon, métriques seules depuis Gold) |
| `spark` | inutile pour consulter ; sert à recalculer les tables |

```bash
docker compose --profile core up -d
docker compose --profile core --profile mlops up -d mlflow
docker compose --profile core --profile viz up -d streamlit        # construit l'image au premier lancement
# -> http://localhost:8501 (autre port : variable STREAMLIT_PORT)

docker compose --profile core --profile viz stop streamlit         # arrêter
docker exec fraudstream-streamlit-1 python test_pages.py           # tester les 7 pages
```
Après une modification du code dans `apps/streamlit/` : `docker compose --profile core --profile viz restart streamlit`.

## Documentation
- `docs/explications/` : une fiche par composant (rôle, choix, fonctionnement, questions).
- `docs/preuves/` : sorties brutes des tests.
- `docs/DECISIONS.md`, `docs/JOURNAL.md`, `docs/BLOCAGES.md`.
- `governance/` : catalogue, rôles, registre RGPD.

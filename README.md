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
| `core` | Kafka (KRaft), PostgreSQL, Kafka Connect/Debezium, Kafka UI | ✅ testé |
| `spark`, `mlops`, `viz`, `gov` | à venir | — |

```bash
docker compose --profile core up -d
bash scripts/register_connector.sh          # enregistre le connecteur CDC Debezium
```
Interfaces : Kafka UI http://localhost:8080 · API Kafka Connect http://localhost:8083

Arrêt : `docker compose --profile core stop` (ou `down` ; `down -v` supprime aussi les données).

## Documentation
- `docs/explications/` : une fiche par composant (rôle, choix, fonctionnement, questions).
- `docs/preuves/` : sorties brutes des tests.
- `docs/DECISIONS.md`, `docs/JOURNAL.md`, `docs/BLOCAGES.md`.

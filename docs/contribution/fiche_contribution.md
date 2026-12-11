# Fiche de contribution — FraudStream

> **À compléter par l'équipe** : noms, lots pris en charge et pourcentages. Les lots ci-dessous découpent le travail réellement livré (référence : commits, `docs/JOURNAL.md`).

## Membres
| Membre | Rôle principal |
|---|---|
| [Nom 1] | |
| [Nom 2] | |
| [Nom 3] | |
| [Nom 4] | |

## Lots de travail livrés
| Lot | Contenu | Fichiers principaux | Preuves | Responsable(s) |
|---|---|---|---|---|
| L1 — Infrastructure | Docker Compose par profils, budget RAM, PostgreSQL, Kafka KRaft, MinIO | `docker-compose.yml`, `infra/` | 01, 03, 07, 08, 09, 12 | |
| L2 — Ingestion et CDC | Debezium, topics, générateur (rejeu, synthétique, anomalies), seed | `infra/debezium/`, `src/sources/`, `scripts/` | 02, 04, 05, 06, 10 | |
| L3 — Lakehouse | Image Spark, Bronze, Silver, pseudonymisation, CDC → état courant | `src/fraudspark/bronze.py`, `silver.py` | 11 | |
| L4 — Qualité | Règles Great Expectations, quarantaine, porte qualité | `quality.py`, `quality_gate.py` | 10, 11, 19a | |
| L5 — Décisionnel | Étoile, `GROUP BY CUBE`, KPI | `gold.py`, `inspect_gold.py` | 13 | |
| L6 — Machine learning | Features sans fuite, LR/RF/GBT, MLflow, promotion | `features.py`, `train.py`, `promote.py`, notebook | 14, 15, 16 | |
| L7 — Scoring | Alertes batch et flux, Kafka `fraud.alerts` | `score.py` | 17, 18 | |
| L8 — Orchestration | DAG quotidien, rejeu Kappa | `airflow/` , `kappa_replay.py` | 19, 21 | |
| L9 — Restitution / supervision | Superset, Prometheus, Grafana, exportateur | `infra/superset/`, `monitoring/` | 23, 24 | |
| L10 — Gouvernance | Catalogue, rôles, registre RGPD, effacement | `governance/`, `erase_client.py`, `build_catalogue.py` | 20, 22 | |
| L11 — Documentation | Fiches d'explication, rapport, slides, démo | `docs/` | — | |

## Répartition (à remplir, total = 100 % par membre et par lot)
| Membre | L1 | L2 | L3 | L4 | L5 | L6 | L7 | L8 | L9 | L10 | L11 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| [Nom 1] | | | | | | | | | | | |
| [Nom 2] | | | | | | | | | | | |
| [Nom 3] | | | | | | | | | | | |
| [Nom 4] | | | | | | | | | | | |

## Outils d'assistance
Une partie du code et de la documentation a été produite avec l'assistance d'un agent d'IA (Claude Code). Les commits concernés portent la mention `Co-Authored-By`. Chaque membre doit être capable d'expliquer les composants de ses lots : voir les fiches `docs/explications/`, sections 5 (explication orale) et 6 (questions).

Signatures : ______________________

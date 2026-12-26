# Rôles et droits d'accès — FraudStream

Principe : **moindre privilège**. Chaque profil n'accède qu'à la couche dont il a besoin ; les données personnelles en clair (Bronze, Kafka, PostgreSQL `bank`) ne sont accessibles qu'à l'ingestion et à l'administration.
Mise en place : `bash scripts/setup_roles.sh` (idempotent). Mots de passe passés par variables d'environnement, jamais commités.

## Matrice des droits

| Rôle | Personnes | Kafka / PostgreSQL `bank` (PII en clair) | Bronze (C3) | Silver (C2) | Gold (C1/C2) | MLflow | `analytics` / Superset |
|---|---|---|---|---|---|---|---|
| **Administrateur plateforme** | équipe projet | lecture/écriture | L/E | L/E | L/E | L/E | admin |
| **svc-ingestion** (compte de service Spark) | — | lecture | L/E | L/E | L/E | — | écriture (publication) |
| **data-scientist** | data science | — | **refusé** | lecture | lecture | L/E artefacts | — |
| **analyste-bi** | décisionnel | — | **refusé** | **refusé** | lecture | — | lecture (Superset) |
| **restitution** (compte de service Streamlit) | — | offsets Kafka seulement | journal Delta seul (comptage) | journal Delta, `quality_results`, quarantaine | lecture | lecture (API) | — |
| **analyste fraude** | équipe anti-fraude | — | — | — | alertes (via Superset) | — | lecture (Superset, rôle Gamma) |

## Implémentation

| Composant | Mécanisme | Fichier |
|---|---|---|
| MinIO (lakehouse) | utilisateurs + politiques IAM S3 par préfixe (`gold/*`, `silver/*`…) | `governance/minio/*.json`, `scripts/setup_roles.sh` |
| PostgreSQL | rôle `superset_lecture` : `SELECT` seul sur `analytics`, `CONNECT` retiré à `PUBLIC` sur `bank`, `mlflow`, `airflow`, `superset` | `scripts/setup_roles.sh` |
| Superset | connexion à `analytics` **avec le rôle `superset_lecture`** ; rôles Superset natifs (Admin / Alpha / Gamma) | configuration Superset |
| Airflow | compte `admin` (démonstration) ; en production : rôles Viewer / Op | `airflow/start_airflow.sh` |
| Secrets | `.env` (ignoré par git), injecté par `docker compose` | `.env.example` |

## Limites (environnement de démonstration)
- Les jobs Spark utilisent encore le compte racine MinIO ; en production ils utiliseraient `svc-ingestion` (politique déjà prête).
- Kafka n'a pas d'authentification (pas de SASL/ACL) : réseau Docker privé uniquement. En production : SASL/SCRAM + ACL par topic.

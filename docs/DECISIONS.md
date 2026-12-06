# Journal des décisions — FraudStream

Chaque décision prise sans validation explicite, avec sa justification.

| # | Date | Décision | Justification |
|---|------|----------|---------------|
| D01 | 06/12 | Le `.gitignore` (qui était **vide**) protège désormais `.env`, `data/raw/`, caches Python, `mlruns/`, checkpoints. | Éviter tout commit accidentel des secrets ou des CSV de 350 Mo (contenant des données personnelles). |
| D02 | 06/12 | Pas de recréation du volume PostgreSQL. | La connexion avec le mot de passe actuel de `.env` fonctionne (preuve 01) ; recréer était inutile. |
| D03 | 06/12 | `REPLICA IDENTITY FULL` sur `clients` et `cartes` (dans `init.sql` + `ALTER` en direct). | Pour obtenir l'état `before` complet dans les événements UPDATE/DELETE (audit, démo « plafond 5000 → 8000 », droit à l'effacement). Coût : WAL un peu plus volumineux, négligeable ici. |
| D04 | 06/12 | Mot de passe du connecteur via `EnvVarConfigProvider` (`${env:POSTGRES_PASSWORD}`). | Le JSON du connecteur est versionné : il ne doit contenir aucun secret. |
| D05 | 06/12 | Convertisseurs JSON **sans schéma** (`schemas.enable=false`), `decimal.handling.mode=string`, `time.precision.mode=connect` (dates en jours/ms epoch). | Messages compacts et lisibles, parsing simple dans Spark avec un schéma explicite ; pas besoin de Schema Registry (économie de RAM). |
| D06 | 06/12 | `connect` et `kafka-ui` dans le profil `core`. | Le CDC est une source de données de base ; Kafka UI sert pendant la démo. Profil `core` mesuré à ~1 Go de RAM réelle (preuve 03). |
| D07 | 06/12 | `provectuslabs/kafka-ui:latest` conservé malgré la règle « pas de latest ». | Exception explicitement autorisée : image déjà présente, évite un téléchargement. |
| D08 | 06/12 | Pas de healthcheck Kafka ; `connect` dépend de `kafka` (`service_started`) et de `postgres` (`service_healthy`). | Un healthcheck Kafka lance une JVM supplémentaire toutes les N secondes (risque OOM) ; Kafka Connect réessaie seul la connexion au broker. |
| D09 | 07/12* | Identifiants MinIO avec valeurs par défaut dans le compose (`${MINIO_ROOT_USER:-fraudstream}`), surchargeables dans `.env`. | Règle : interdiction de modifier `.env`. Les valeurs par défaut ne servent qu'en local ; `.env.example` documente les variables à définir. |
| D10 | 07/12* | Image `bitnamilegacy/minio:2025.4.22` au lieu de `minio/minio`. | `minio/minio` (Docker Hub) et `quay.io/minio/minio` ne sont plus téléchargeables (3 tentatives). L'image Bitnami archivée embarque le binaire officiel MinIO 2025-04-22, version fixée ; elle crée le bucket via `MINIO_DEFAULT_BUCKETS`. |
| D11 | 07/12* | Topic `transactions` en rétention infinie (`retention.ms=-1`). | En Kappa le journal est la source de vérité ; le rejeu du 13/12 doit encore pouvoir partir de `earliest`. Coût disque mesuré : ~830 Mo pour 1,85 M messages compressés lz4. |
| D12 | 07/12* | Volume nommé `kafka_data` + `KAFKA_LOG_DIRS=/var/lib/kafka/data`. | Sans lui, les journaux étaient dans la couche éphémère du conteneur (`/tmp/kafka-logs`) : un `down` effaçait l'historique, incompatible avec Kappa. |
| D13 | 07/12* | Messages `transactions` : toutes les valeurs en texte + `row_idx` (index CSV) + `source_file`. | Bronze = brut ; typage et suppression de l'index en Silver ; `source_file` permet le découpage temporel train/test du ML. |
| D14 | 07/12* | Le topic `transactions` contient d'abord tout l'historique (rejeu chronologique), puis seulement des synthétiques. | Évite que le watermark (heure d'événement) de Silver rejette l'historique 2019-2020 comme « en retard ». |
| D15 | 07/12* | Référentiel commerçants : catégorie la plus fréquente pour les 7 commerçants multi-catégories ; `merchant_id` = SHA-1 tronqué du nom ; nom nettoyé sans `fraud_`. | Une fiche unique par commerçant (dimension `dim_merchant`) ; le préfixe `fraud_` ne signifie rien et ne doit pas tromper. |
| D16 | 07/12* | Environnement virtuel Python 3.11 (`.venv`, versions fixées dans `requirements.txt`). | Les wheels `confluent-kafka` / `psycopg2-binary` sont fiables en 3.11 ; isolation des autres projets. |

\* Phase du 7 décembre, réalisée en avance le 6 décembre au soir.

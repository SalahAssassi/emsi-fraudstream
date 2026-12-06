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

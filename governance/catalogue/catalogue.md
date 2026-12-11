# Catalogue de données FraudStream

> Généré par `src/fraudspark/build_catalogue.py` à partir de `catalogue.yaml`, **vérifié contre les schémas Delta réels**. Ne pas modifier à la main.

- Tables cataloguées : **23** ; colonnes documentées : **234**
- Étiquettes : `PII.direct` × 3, `PII.financier` × 12, `PII.indirect` × 18, `PII.localisation` × 7, `pseudonymise` × 12, `technique` × 80
- Contrôles : **OK**

## Lignage

```mermaid
flowchart LR
  kafka_transactions[("kafka.transactions")]
  kafka_cdc_public_clients[("kafka.cdc.public.clients")]
  kafka_cdc_public_cartes[("kafka.cdc.public.cartes")]
  kafka_ref_merchants[("kafka.ref.merchants")]
  mlflow_registre[("mlflow.registre")]
  kafka_transactions --> bronze_transactions
  kafka_cdc_public_clients --> bronze_cdc
  kafka_cdc_public_cartes --> bronze_cdc
  kafka_ref_merchants --> bronze_merchants
  bronze_transactions --> silver_transactions
  bronze_transactions --> silver_transactions_rejected
  bronze_transactions --> silver_quality_results
  bronze_cdc --> silver_cartes
  bronze_cdc --> silver_clients
  bronze_merchants --> silver_merchants
  silver_transactions --> gold_dim_date
  silver_cartes --> gold_dim_card
  silver_clients --> gold_dim_client
  silver_merchants --> gold_dim_merchant
  silver_transactions --> gold_fact_transactions
  silver_cartes --> gold_fact_transactions
  gold_fact_transactions --> gold_cube_fraude
  gold_dim_client --> gold_cube_fraude
  gold_dim_time --> gold_cube_fraude
  gold_fact_transactions --> gold_kpi_daily
  gold_fraud_alerts --> gold_kpi_daily
  gold_fact_transactions --> gold_agg_categorie
  gold_fact_transactions --> gold_agg_etat
  gold_dim_client --> gold_agg_etat
  gold_fact_transactions --> gold_agg_heatmap
  silver_transactions --> gold_features_transactions
  gold_features_transactions --> gold_ml_metrics
  gold_features_transactions --> gold_fraud_alerts
  silver_transactions --> gold_fraud_alerts
  silver_cartes --> gold_fraud_alerts
  mlflow_registre --> gold_fraud_alerts
  gold_kpi_daily -.-> analytics_kpi_daily
  gold_agg_categorie -.-> analytics_agg_categorie
  gold_agg_etat -.-> analytics_agg_etat
  gold_agg_heatmap -.-> analytics_agg_heatmap
  gold_cube_fraude -.-> analytics_cube_fraude
  gold_ml_metrics -.-> analytics_ml_metrics
  gold_fraud_alerts -.-> analytics_fraud_alerts
  silver_quality_results -.-> analytics_quality_results
```

## Tables

| Table | Niveau | Propriétaire | Lignes | Dernière version Delta | Job |
|---|---|---|---|---|---|
| `bronze.transactions` | C3 | Équipe data engineering (Bronze, Kafka, CDC) | 1,854,381 | v12 (STREAMING UPDATE, 11/12/2026 17:25) | `src/fraudspark/bronze.py` |
| `bronze.cdc` | C3 | Équipe data engineering (Bronze, Kafka, CDC) | 2,060 | v1 (STREAMING UPDATE, 11/12/2026 17:25) | `src/fraudspark/bronze.py` |
| `bronze.merchants` | C1 | Équipe data engineering (Bronze, Kafka, CDC) | 693 | v0 (STREAMING UPDATE, 06/12/2026 20:30) | `src/fraudspark/bronze.py` |
| `silver.transactions` | C2 | Équipe data engineering (Silver, Great Expectations) | 1,854,220 | v6 (MERGE, 11/12/2026 17:26) | `src/fraudspark/silver.py` |
| `silver.transactions_rejected` | C2 | Équipe data engineering (Silver, Great Expectations) | 91 | v6 (WRITE, 11/12/2026 17:25) | `src/fraudspark/silver.py` |
| `silver.quality_results` | C1 | Équipe data engineering (Silver, Great Expectations) | 91 | v6 (WRITE, 11/12/2026 17:25) | `src/fraudspark/silver.py` |
| `silver.cartes` | C2 | Équipe data engineering (Silver, Great Expectations) | 1,000 | v1 (MERGE, 11/12/2026 17:25) | `src/fraudspark/silver.py` |
| `silver.clients` | C2 | Équipe data engineering (Silver, Great Expectations) | 1,000 | v1 (MERGE, 11/12/2026 17:25) | `src/fraudspark/silver.py` |
| `silver.merchants` | C1 | Équipe data engineering (Silver, Great Expectations) | 693 | v0 (WRITE, 06/12/2026 20:35) | `src/fraudspark/silver.py` |
| `gold.dim_date` | C1 | Équipe BI (Gold, Superset) | 732 | v3 (WRITE, 11/12/2026 17:08) | `src/fraudspark/gold.py` |
| `gold.dim_time` | C1 | Équipe BI (Gold, Superset) | 24 | v3 (WRITE, 11/12/2026 17:08) | `src/fraudspark/gold.py` |
| `gold.dim_card` | C2 | Équipe BI (Gold, Superset) | 999 | v3 (WRITE, 11/12/2026 17:08) | `src/fraudspark/gold.py` |
| `gold.dim_client` | C2 | Équipe BI (Gold, Superset) | 999 | v3 (WRITE, 11/12/2026 17:08) | `src/fraudspark/gold.py` |
| `gold.dim_merchant` | C1 | Équipe BI (Gold, Superset) | 693 | v3 (WRITE, 11/12/2026 17:08) | `src/fraudspark/gold.py` |
| `gold.fact_transactions` | C2 | Équipe BI (Gold, Superset) | 1,854,214 | v3 (WRITE, 11/12/2026 17:08) | `src/fraudspark/gold.py` |
| `gold.cube_fraude` | C1 | Équipe BI (Gold, Superset) | 481 | v3 (WRITE, 11/12/2026 17:08) | `src/fraudspark/gold.py` |
| `gold.kpi_daily` | C1 | Équipe BI (Gold, Superset) | 732 | v3 (WRITE, 11/12/2026 17:08) | `src/fraudspark/gold.py` |
| `gold.agg_categorie` | C1 | Équipe BI (Gold, Superset) | 14 | v3 (WRITE, 11/12/2026 17:08) | `src/fraudspark/gold.py` |
| `gold.agg_etat` | C1 | Équipe BI (Gold, Superset) | 51 | v3 (WRITE, 11/12/2026 17:08) | `src/fraudspark/gold.py` |
| `gold.agg_heatmap` | C1 | Équipe BI (Gold, Superset) | 168 | v3 (WRITE, 11/12/2026 17:08) | `src/fraudspark/gold.py` |
| `gold.features_transactions` | C2 | Équipe data science (features, modèles, alertes) | 1,854,214 | v2 (WRITE, 11/12/2026 16:49) | `src/fraudspark/features.py` |
| `gold.ml_metrics` | C1 | Équipe data science (features, modèles, alertes) | 7 | v2 (WRITE, 11/12/2026 17:06) | `src/fraudspark/train.py` |
| `gold.fraud_alerts` | C2 | Équipe data science (features, modèles, alertes) | 14,586 | v4 (MERGE, 11/12/2026 17:27) | `src/fraudspark/score.py` |

### `bronze.transactions` — C3

Messages Kafka bruts des transactions, sans transformation, avec métadonnées de lignage

Sources : `kafka.transactions`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `key` | string | `PII.financier` `PII.direct` | cc_num en clair (clé Kafka) |
| `value` | string | `PII.direct` `PII.financier` `PII.localisation` | JSON brut : nom, adresse, date de naissance, PAN |
| `kafka_topic` | string | `technique` | lignage |
| `kafka_partition` | int | `technique` | lignage |
| `kafka_offset` | bigint | `technique` | lignage (rejeu précis) |
| `kafka_timestamp` | timestamp | `technique` | heure d'arrivée dans Kafka |
| `ingested_at` | timestamp | `technique` | heure d'écriture Bronze |
| `source` | string | `technique` | origine du message |
| `ingest_date` | date | `technique` | partition |

### `bronze.cdc` — C3

Événements CDC bruts (clients, cartes)

Sources : `kafka.cdc.public.clients`, `kafka.cdc.public.cartes`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `key` | string | `technique` | clé primaire source |
| `value` | string | `PII.direct` `PII.financier` | enveloppe Debezium before/after |
| `kafka_topic` | string | `technique` |  |
| `kafka_partition` | int | `technique` |  |
| `kafka_offset` | bigint | `technique` |  |
| `kafka_timestamp` | timestamp | `technique` |  |
| `ingested_at` | timestamp | `technique` |  |
| `source` | string | `technique` |  |
| `ingest_date` | date | `technique` |  |

### `bronze.merchants` — C1

Référentiel commerçants brut

Sources : `kafka.ref.merchants`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `key` | string | `technique` |  |
| `value` | string |  | JSON commerçant (personne morale) |
| `kafka_topic` | string | `technique` |  |
| `kafka_partition` | int | `technique` |  |
| `kafka_offset` | bigint | `technique` |  |
| `kafka_timestamp` | timestamp | `technique` |  |
| `ingested_at` | timestamp | `technique` |  |
| `source` | string | `technique` |  |
| `ingest_date` | date | `technique` |  |

### `silver.transactions` — C2

Transactions valides, dédoublonnées, typées et pseudonymisées

Sources : `bronze.transactions`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `trans_num` | string | `technique` | identifiant de transaction |
| `trans_ts` | timestamp |  | horodatage métier |
| `trans_date` | date |  | partition |
| `card_hash` | string | `pseudonymise` | SHA-256 salé de cc_num |
| `cc_masked` | string | `pseudonymise` | PAN masqué 6+4 |
| `merchant` | string |  | nom du commerçant |
| `merchant_id` | string |  | clé commerçant |
| `category` | string |  | catégorie de dépense |
| `amt` | double | `PII.financier` | montant |
| `gender` | string | `PII.indirect` | genre |
| `city` | string | `PII.indirect` | ville |
| `state` | string | `PII.indirect` | État |
| `zip3` | string | `PII.indirect` | code postal généralisé (3 chiffres) |
| `client_lat` | double | `PII.localisation` | arrondie à 2 décimales |
| `client_long` | double | `PII.localisation` | arrondie à 2 décimales |
| `city_pop` | int |  | population de la ville |
| `age_band` | string | `PII.indirect` | tranche d'âge (remplace dob) |
| `merch_lat` | double |  | position commerçant |
| `merch_long` | double |  | position commerçant |
| `is_fraud` | int |  | label |
| `source_file` | string | `technique` | fraudTrain / fraudTest / synthetic |
| `kafka_partition` | int | `technique` |  |
| `kafka_offset` | bigint | `technique` |  |
| `kafka_timestamp` | timestamp | `technique` |  |
| `silver_processed_at` | timestamp | `technique` |  |

### `silver.transactions_rejected` — C2

Quarantaine : lignes rejetées par les règles de qualité, avec motifs

Sources : `bronze.transactions`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `trans_num` | string | `technique` |  |
| `trans_date_trans_time` | string |  | horodatage brut |
| `category` | string |  |  |
| `amt` | double | `PII.financier` |  |
| `is_fraud` | int |  |  |
| `gender` | string | `PII.indirect` |  |
| `cc_masked` | string | `pseudonymise` | PAN masqué |
| `rejection_reasons` | array<string> |  | codes des règles violées |
| `kafka_partition` | int | `technique` | lien vers Bronze |
| `kafka_offset` | bigint | `technique` | lien vers Bronze |
| `kafka_timestamp` | timestamp | `technique` |  |
| `batch_id` | int | `technique` |  |
| `rejected_at` | timestamp | `technique` |  |

### `silver.quality_results` — C1

Résultats Great Expectations par micro-batch et par expectation

Sources : `bronze.transactions`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `batch_id` | bigint | `technique` |  |
| `column` | string | `technique` |  |
| `details` | string |  | échantillon de valeurs non conformes |
| `element_count` | bigint | `technique` |  |
| `expectation` | string | `technique` |  |
| `success` | boolean | `technique` |  |
| `suite` | string | `technique` |  |
| `unexpected_count` | bigint | `technique` |  |
| `unexpected_percent` | double | `technique` |  |
| `validated_at` | timestamp | `technique` |  |

### `silver.cartes` — C2

État courant des cartes (CDC), pseudonymisé

Sources : `bronze.cdc`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `card_id` | int | `technique` |  |
| `card_hash` | string | `pseudonymise` |  |
| `cc_masked` | string | `pseudonymise` |  |
| `client_id` | int | `technique` | identifiant technique du client |
| `plafond` | decimal(10,2) | `PII.financier` |  |
| `statut` | string |  | active / bloquee / expiree |
| `created_at` | timestamp | `technique` |  |
| `updated_at` | timestamp | `technique` |  |
| `cdc_op` | string | `technique` |  |
| `cdc_ts` | timestamp | `technique` |  |

### `silver.clients` — C2

État courant des clients (CDC) sans nom, adresse, métier ni date de naissance

Sources : `bronze.cdc`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `client_id` | int | `technique` |  |
| `gender` | string | `PII.indirect` |  |
| `city` | string | `PII.indirect` |  |
| `state` | string | `PII.indirect` |  |
| `zip3` | string | `PII.indirect` |  |
| `client_lat` | double | `PII.localisation` |  |
| `client_long` | double | `PII.localisation` |  |
| `city_pop` | int |  |  |
| `age_band` | string | `PII.indirect` |  |
| `updated_at` | timestamp | `technique` |  |
| `cdc_op` | string | `technique` |  |
| `cdc_ts` | timestamp | `technique` |  |

### `silver.merchants` — C1

Référentiel commerçants (dernier état)

Sources : `bronze.merchants`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `merchant_id` | string | `technique` |  |
| `merchant` | string |  |  |
| `merchant_name` | string |  |  |
| `category` | string |  |  |
| `updated_at` | string | `technique` |  |
| `cdc_op` | string | `technique` |  |

### `gold.dim_date` — C1

Dimension calendrier

Sources : `silver.transactions`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `date_key` | int | `technique` |  |
| `date` | date |  |  |
| `annee` | int |  |  |
| `trimestre` | int |  |  |
| `mois` | int |  |  |
| `nom_mois` | string |  |  |
| `jour` | int |  |  |
| `jour_semaine` | int |  |  |
| `nom_jour` | string |  |  |
| `week_end` | boolean |  |  |

### `gold.dim_time` — C1

Dimension heure / période de la journée

Sources : —

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `heure` | int |  |  |
| `periode` | string |  |  |
| `est_nuit` | boolean |  |  |

### `gold.dim_card` — C2

Dimension carte

Sources : `silver.cartes`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `card_hash` | string | `pseudonymise` |  |
| `cc_masked` | string | `pseudonymise` |  |
| `client_id` | int | `technique` |  |
| `plafond` | decimal(10,2) | `PII.financier` |  |
| `statut` | string |  |  |
| `statut_maj_le` | timestamp | `technique` |  |

### `gold.dim_client` — C2

Dimension client (généralisée)

Sources : `silver.clients`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `client_id` | int | `technique` |  |
| `genre` | string | `PII.indirect` |  |
| `tranche_age` | string | `PII.indirect` |  |
| `ville` | string | `PII.indirect` |  |
| `etat` | string | `PII.indirect` |  |
| `zip3` | string | `PII.indirect` |  |
| `population_ville` | int |  |  |
| `client_lat` | double | `PII.localisation` |  |
| `client_long` | double | `PII.localisation` |  |

### `gold.dim_merchant` — C1

Dimension commerçant

Sources : `silver.merchants`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `merchant_id` | string | `technique` |  |
| `nom_commercant` | string |  |  |
| `categorie_principale` | string |  |  |

### `gold.fact_transactions` — C2

Fait transaction (grain : une transaction)

Sources : `silver.transactions`, `silver.cartes`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `trans_num` | string | `technique` |  |
| `date_key` | int | `technique` |  |
| `heure` | int |  |  |
| `card_hash` | string | `pseudonymise` |  |
| `client_id` | int | `technique` |  |
| `merchant_id` | string | `technique` |  |
| `categorie` | string |  |  |
| `montant` | double | `PII.financier` |  |
| `est_fraude` | int |  |  |
| `trans_ts` | timestamp |  |  |
| `source_file` | string | `technique` |  |

### `gold.cube_fraude` — C1

GROUP BY CUBE catégorie × tranche d'âge × période

Sources : `gold.fact_transactions`, `gold.dim_client`, `gold.dim_time`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `categorie` | string |  |  |
| `tranche_age` | string |  |  |
| `periode` | string |  |  |
| `niveau_agregation` | bigint | `technique` |  |
| `nb_transactions` | bigint |  |  |
| `nb_fraudes` | bigint |  |  |
| `taux_fraude_pct` | double |  |  |
| `montant_total` | double |  |  |
| `montant_fraude` | double |  |  |

### `gold.kpi_daily` — C1

Indicateurs journaliers

Sources : `gold.fact_transactions`, `gold.fraud_alerts`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `date` | date |  |  |
| `date_key` | int | `technique` |  |
| `nb_transactions` | bigint |  |  |
| `nb_fraudes` | bigint |  |  |
| `taux_fraude_pct` | double |  |  |
| `montant_total` | double |  |  |
| `montant_fraude` | double |  |  |
| `panier_moyen` | double |  |  |
| `nb_cartes_actives` | bigint |  |  |
| `nb_alertes` | bigint |  |  |

### `gold.agg_categorie` — C1

Fraude par catégorie

Sources : `gold.fact_transactions`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `categorie` | string |  |  |
| `nb_transactions` | bigint |  |  |
| `nb_fraudes` | bigint |  |  |
| `taux_fraude_pct` | double |  |  |
| `montant_fraude` | double |  |  |

### `gold.agg_etat` — C1

Fraude par État

Sources : `gold.fact_transactions`, `gold.dim_client`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `etat` | string |  |  |
| `nb_transactions` | bigint |  |  |
| `nb_fraudes` | bigint |  |  |
| `taux_fraude_pct` | double |  |  |

### `gold.agg_heatmap` — C1

Fraude par jour de semaine × heure

Sources : `gold.fact_transactions`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `jour_semaine` | int |  |  |
| `nom_jour` | string |  |  |
| `heure` | int |  |  |
| `nb_transactions` | bigint |  |  |
| `nb_fraudes` | bigint |  |  |
| `taux_fraude_pct` | double |  |  |

### `gold.features_transactions` — C2

Features ML par transaction, calculées sur le seul passé de la carte

Sources : `silver.transactions`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `trans_num` | string | `technique` |  |
| `trans_ts` | timestamp |  |  |
| `card_hash` | string | `pseudonymise` |  |
| `cc_masked` | string | `pseudonymise` |  |
| `merchant_id` | string | `technique` |  |
| `source_file` | string | `technique` |  |
| `amt` | double | `PII.financier` |  |
| `log_amt` | double |  |  |
| `ratio_moyenne_carte` | double |  |  |
| `nb_tx_1h` | bigint |  |  |
| `nb_tx_24h` | bigint |  |  |
| `montant_24h` | double | `PII.financier` |  |
| `secondes_depuis_prec` | double |  |  |
| `distance_km` | double |  |  |
| `heure` | int |  |  |
| `jour_semaine` | int |  |  |
| `est_nuit` | int |  |  |
| `log_city_pop` | double |  |  |
| `category` | string |  |  |
| `age_band` | string | `PII.indirect` |  |
| `gender` | string | `PII.indirect` |  |
| `is_fraud` | int |  |  |

### `gold.ml_metrics` — C1

Métriques des modèles entraînés

Sources : `gold.features_transactions`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `duree_entrainement_s` | double |  |  |
| `modele` | string |  |  |
| `run_id` | string | `technique` |  |
| `seuil` | double |  |  |
| `test_auc_pr` | double |  |  |
| `test_auc_roc` | double |  |  |
| `test_f1` | double |  |  |
| `test_fn` | double |  |  |
| `test_fp` | double |  |  |
| `test_precision` | double |  |  |
| `test_rappel` | double |  |  |
| `test_tn` | double |  |  |
| `test_tp` | double |  |  |
| `trained_at` | string | `technique` |  |
| `val_auc_pr` | double |  |  |
| `val_f1` | double |  |  |

### `gold.fraud_alerts` — C2

Alertes de fraude (score ML, carte bloquée, dépassement de plafond), aussi publiées dans Kafka fraud.alerts

Sources : `gold.features_transactions`, `silver.transactions`, `silver.cartes`, `mlflow.registre`

| Colonne | Type | Étiquettes | Description |
|---|---|---|---|
| `trans_num` | string | `technique` |  |
| `trans_ts` | timestamp |  |  |
| `card_hash` | string | `pseudonymise` |  |
| `cc_masked` | string | `pseudonymise` |  |
| `merchant_id` | string | `technique` |  |
| `category` | string |  |  |
| `amt` | double | `PII.financier` |  |
| `score` | double |  |  |
| `seuil` | double |  |  |
| `motifs` | array<string> |  |  |
| `statut_carte` | string |  |  |
| `plafond` | decimal(10,2) | `PII.financier` |  |
| `label_connu` | int |  |  |
| `source_file` | string | `technique` |  |
| `version_modele` | string | `technique` |  |
| `mode` | string | `technique` |  |
| `alerte_creee_le` | timestamp | `technique` |  |

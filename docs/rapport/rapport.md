# FraudStream — Plateforme Big Data de détection de fraude bancaire en temps réel

**Projet de fin de module Big Data — EMSI, 5ᵉ année IIR**
**Soutenance : 13 décembre 2026**

> Tous les chiffres de ce rapport proviennent de commandes réellement exécutées ; la sortie de chacune est conservée dans `docs/preuves/` (le numéro de preuve est indiqué entre crochets, par exemple [P15]).

---

## Table des matières
1. Introduction et contexte
2. Données sources
3. Architecture générale
4. Ingestion : Kafka, CDC Debezium et générateur
5. Lakehouse : Bronze, Silver, qualité des données
6. Couche Gold : modèle en étoile et cube OLAP
7. Machine learning : features, modèles, MLflow
8. Scoring et alertes en temps réel
9. Orchestration Airflow et rejeu Kappa
10. Restitution et supervision
11. Gouvernance et conformité RGPD
12. Contraintes d'exploitation : RAM, disque, sécurité
13. Difficultés rencontrées et enseignements
14. Bilan et perspectives
Annexes : décisions, preuves, commandes

---

## 1. Introduction et contexte

### 1.1 Problématique
La fraude à la carte bancaire coûte chaque année plusieurs centaines de millions d'euros aux banques européennes. Pour être utile, une détection doit intervenir **pendant** la transaction ou dans les secondes qui suivent ; une analyse le lendemain ne permet plus de bloquer la carte. Il faut donc :
- ingérer un flux continu de transactions et les changements des référentiels clients et cartes (une carte bloquée, un plafond modifié) ;
- nettoyer et contrôler la qualité de ces données sans arrêter le flux ;
- calculer, pour chaque transaction, des indicateurs sur l'historique de la carte, puis un score de risque ;
- produire des alertes exploitables et des tableaux de bord pour les analystes ;
- garantir la traçabilité, la protection des données personnelles et la possibilité de retraiter l'historique.

### 1.2 Objectifs du projet
Nous avons construit **FraudStream**, une plateforme complète, conteneurisée et reproductible sur un poste de travail, qui couvre la chaîne de bout en bout : sources → Kafka → lakehouse Delta (Bronze/Silver/Gold) → machine learning → alertes → restitution, orchestrée par Airflow, supervisée par Prometheus/Grafana et gouvernée (catalogue, rôles, RGPD).

### 1.3 Démarche
Nous avons travaillé par phases courtes, chacune suivant le même cycle : **construire → tester → conserver la preuve → documenter → commiter**. Chaque choix technique est consigné dans `docs/DECISIONS.md` (40 décisions), chaque blocage dans `docs/BLOCAGES.md`, et chaque composant possède une fiche d'explication (`docs/explications/`, 15 fiches).

---

## 2. Données sources

### 2.1 Le jeu de données
Nous utilisons le jeu public « Credit Card Transactions Fraud Detection » (Kaggle), généré par le simulateur Sparkov. Les données sont **synthétiques** : aucune personne réelle n'est concernée, mais elles ont la structure de vraies données bancaires (nom, adresse, date de naissance, numéro de carte en clair). Nous les avons donc traitées comme des données personnelles réelles.

Profil mesuré [P04] :

| | fraudTrain.csv | fraudTest.csv | Total |
|---|---|---|---|
| Transactions | 1 296 675 | 555 719 | **1 852 394** |
| Fraudes | 7 506 (0,579 %) | 2 145 (0,386 %) | 9 651 (0,521 %) |
| Période | 01/01/2019 → 21/06/2020 | 21/06/2020 → 31/12/2020 | 2 ans |
| Cartes | 983 | 924 | 999 |
| Commerçants / catégories | 693 / 14 | 693 / 14 | 693 / 14 |

Le **déséquilibre extrême** (une fraude pour environ 190 transactions) conditionne toute la partie apprentissage (§ 7).

### 2.2 Pièges du jeu de données identifiés
- une première colonne d'index sans nom, à ignorer ;
- le préfixe `fraud_` devant **tous** les noms de commerçants, qui ne signifie rien (un modèle naïf pourrait croire à un indice) ;
- `unix_time` décalé de 7 ans par rapport à `trans_date_trans_time` : nous utilisons uniquement la date lisible ;
- des virgules dans des champs entre guillemets (noms de commerçants, métiers) ;
- `cc_num` (11 à 19 chiffres) et `zip` doivent rester du **texte** : en nombre, on perd les zéros de tête ou on arrondit ;
- les données personnelles sont en clair.

### 2.3 Sources simulées
Pour reproduire un système d'information bancaire réaliste, nous avons séparé les données en trois sources :
1. **Base opérationnelle PostgreSQL `bank`** : tables `clients` (999) et `cartes` (999, avec plafond et statut active/bloquée/expirée), alimentées par `seed_bank.py` à partir du jeu de données [P04].
2. **Flux de transactions** : `transaction_generator.py` publie dans Kafka soit le rejeu chronologique des fichiers CSV (1 852 394 messages en 59 s [P05]), soit des transactions synthétiques en continu, soit des **anomalies volontaires** (9 types de corruption, JSON illisible, doublons) pour tester la qualité [P10].
3. **Référentiel commerçants** : `publish_merchants.py` publie 693 commerçants dans un topic compacté.
Un simulateur (`cdc_simulator.py`) modifie en continu la base (plafonds, blocages, déménagements) pour alimenter le CDC.

---

## 3. Architecture générale

### 3.1 Vue d'ensemble

```
 PostgreSQL bank ──Debezium (CDC)──┐
 Générateur de transactions ───────┼──> Kafka (KRaft) ──> Spark Structured Streaming
 Référentiel commerçants ──────────┘          │                  │
                                              │     Bronze ──> Silver ──> Gold (Delta Lake sur MinIO)
                                              │      brut     qualité GE   étoile, CUBE, KPI, features
                                              │               pseudonymisé        │
                                              │                                   ├──> MLflow (LR, RF, GBT, registre)
                                              │                                   ├──> Scoring ──> gold.fraud_alerts
                                              └────────────────── fraud.alerts <──┘
                       Airflow (orchestration) · Superset (restitution) · Prometheus/Grafana (supervision)
                       Catalogue + rôles + registre RGPD (gouvernance)
```

### 3.2 Choix d'une architecture Kappa
Nous avons choisi une architecture **Kappa** plutôt que Lambda (fiche 12) :
- **une seule chaîne de traitement** (Spark Structured Streaming), au lieu d'une chaîne batch et d'une chaîne temps réel qui implémentent deux fois la même logique et finissent par diverger ;
- **Kafka est la source de vérité** : le topic `transactions` a une rétention infinie (D11) et un volume persistant (D12) ;
- pour retraiter l'historique (nouvelle règle, correction d'un bug), on **rejoue le journal** depuis le premier message avec le même code, dans des tables versionnées `_v2`, puis on compare avant de basculer.

Les traitements naturellement « batch » (cube OLAP, entraînement) lisent les tables Delta produites par le flux : la vérité vient toujours du journal.

### 3.3 Lakehouse en médaillon
| Couche | Contenu | Données personnelles |
|---|---|---|
| **Bronze** | messages Kafka bruts + métadonnées (topic, partition, offset, horodatage) | en clair (niveau C3) |
| **Silver** | données typées, validées, dédoublonnées, pseudonymisées ; quarantaine des lignes invalides ; état courant des référentiels issu du CDC | pseudonymisées (C2) |
| **Gold** | modèle en étoile, cube, KPI, features ML, alertes | pseudonymisées ou agrégées (C2/C1) |

Format **Delta Lake** : transactions ACID sur un stockage objet, MERGE (upsert, suppression), historique des versions (time travel), écriture idempotente des micro-batchs. Stockage **MinIO** (compatible S3), qui joue le rôle de HDFS ou d'un bucket cloud.

### 3.4 Pile technique et versions
| Composant | Version | Profil Docker |
|---|---|---|
| Apache Kafka (KRaft, sans ZooKeeper) | 3.8.0 | `core` |
| PostgreSQL | 16 | `core` |
| Kafka Connect + Debezium | 2.7 | `core` |
| MinIO | 2025.4.22 (bitnamilegacy) | `core` |
| Apache Spark + Delta Lake | 4.0.0 / 4.0.0 | `spark` |
| Great Expectations | 1.11.3 | `spark` (image) |
| MLflow | 3.1.1 | `mlops` |
| Apache Airflow (LocalExecutor) | 2.10.5 | `mlops` |
| Apache Superset | 4.1.2 | `viz` |
| Prometheus / Grafana | 3.1.0 / 11.4.0 | `viz` |

Toutes les versions sont figées, aucune image `latest` hormis Kafka UI (déjà présente). Chaque service a une limite mémoire (`mem_limit`) et aucun n'a de politique de redémarrage automatique.

---

## 4. Ingestion : Kafka, CDC Debezium et générateur

### 4.1 Kafka en mode KRaft
Kafka 3.8 fonctionne sans ZooKeeper (le contrôleur Raft est intégré), ce qui économise un conteneur. Deux écouteurs : `kafka:9092` pour les conteneurs, `localhost:29092` pour les scripts du poste.

| Topic | Partitions | Particularité |
|---|---|---|
| `transactions` | 3 | clé = numéro de carte (ordre garanti par carte), rétention infinie (rejeu Kappa) |
| `cdc.public.clients`, `cdc.public.cartes` | 3 | produits par Debezium ; rétention infinie (D33) |
| `ref.merchants` | 1 | **compacté** : dernier état de chaque commerçant |
| `fraud.alerts` | 3 | alertes produites par le scoring |

Persistance prouvée : après suppression et recréation du conteneur, tous les messages sont toujours présents [P09].

### 4.2 Capture des changements (CDC) avec Debezium
Les référentiels clients et cartes vivent dans PostgreSQL. Plutôt que de les exporter périodiquement, nous capturons **chaque modification** dans le journal de transactions (WAL) de PostgreSQL avec Debezium :
- `wal_level=logical`, plugin `pgoutput`, slot de réplication dédié, publication filtrée sur les deux tables ;
- `REPLICA IDENTITY FULL` : l'état « avant » complet figure dans chaque message de mise à jour ;
- le mot de passe n'apparaît pas dans la configuration du connecteur : il est injecté par `${env:POSTGRES_PASSWORD}` (EnvVarConfigProvider).

Test d'acceptation : un INSERT puis un UPDATE sur `cartes` produisent les événements `c` puis `u` avec les états avant/après [P02].

### 4.3 Générateur et tests de charge
Le rejeu complet (1 852 394 messages) prend **59 s** (~31 000 messages/s) avec un producteur idempotent (`acks=all`, compression lz4) [P05]. Le mode continu génère des transactions synthétiques sur les 999 vraies cartes, à débit et taux de fraude paramétrables [P06].

---

## 5. Lakehouse : Bronze, Silver, qualité des données

### 5.1 Bronze
Trois flux Spark Structured Streaming (transactions, CDC, commerçants) écrivent les messages **sans transformation**, avec leurs métadonnées Kafka. Bronze permet de rejouer précisément un message (lignage par topic/partition/offset) et sépare l'ingestion, qui ne doit jamais échouer, de la validation. Volumes après chargement : 1 853 775 transactions, 2 058 événements CDC, 693 commerçants [P11].

### 5.2 Silver : typage, déduplication, pseudonymisation
Pour chaque micro-batch :
1. **Typage tolérant** : `try_cast` et `try_to_timestamp` (le mode ANSI de Spark 4 ferait échouer tout le job sur une valeur comme « douze ») ;
2. **Contrôle qualité** (§ 5.3) et **quarantaine** des lignes invalides avec leurs motifs ;
3. **Déduplication** à deux niveaux : `dropDuplicatesWithinWatermark` (10 min sur l'heure d'arrivée Kafka) puis MERGE insert-only sur `trans_num` (garantit l'unicité même entre micro-batchs) ;
4. **Pseudonymisation** : numéro de carte → SHA-256 salé (`card_hash`) + PAN masqué 6+4 ; suppression du nom, prénom, adresse et métier ; date de naissance → tranche d'âge ; code postal → 3 chiffres ; coordonnées arrondies à ~1 km ;
5. **CDC → état courant** : MERGE upsert/delete des clients et cartes.

Les écritures sont **idempotentes** (`txnAppId`/`txnVersion`) : après le crash volontaire provoqué par une valeur invalide, le job a repris au batch 3 sans dupliquer les batchs 0 à 2.

Résultat [P11] : 1 853 614 transactions valides, **0 doublon**, **aucune colonne nominative**, 91 lignes en quarantaine, 999 cartes et 999 clients.

### 5.3 Great Expectations et quarantaine
Treize règles sont définies **une seule fois** (`quality.py`) et servent à la fois à Great Expectations (rapport de qualité par micro-batch, table `silver.quality_results`) et au routage en quarantaine : identifiant non nul, date valide, montant présent et entre 0 et 50 000, catégorie connue, genre M/F, label 0/1, coordonnées plausibles, format du numéro de carte, etc.

Le test d'injection [P10] (doublons, JSON illisible, montants négatifs, catégorie inconnue « crypto_casino », latitude 123,4567…) montre que **toutes** les lignes défectueuses sont isolées avec leurs motifs, sans arrêter le flux.

### 5.4 Porte qualité
Avant de publier des indicateurs, le DAG quotidien passe par une **porte qualité** (`quality_gate.py`) qui arrête la chaîne si le taux de quarantaine dépasse 1 % ou si une expectation dépasse 1 % de non-conformité. Lors de la première exécution réelle, la porte a **arrêté la chaîne** [P19a] : le micro-batch d'injection d'anomalies (38 lignes, dont 16,2 % de catégorie inconnue) dépassait le seuil. Nous avons jugé le critère mal calibré (un batch de 38 lignes pesait autant qu'un batch de 253 678) et l'avons remplacé par un taux **pondéré par le volume** sur 24 h (D36) : 0,0006 % au pire, la chaîne continue. Cet épisode montre l'intérêt d'une porte : elle s'est déclenchée pour une vraie raison, et sa règle a été rendue plus juste, pas plus laxiste (le seuil reste à 1 %).

---

## 6. Couche Gold : modèle en étoile et cube OLAP

### 6.1 Modèle en étoile
| Table | Grain | Lignes [P13] |
|---|---|---|
| `fact_transactions` | une transaction | 1 853 614 |
| `dim_date` | un jour | 731 |
| `dim_time` | une heure (période de la journée) | 24 |
| `dim_card` | une carte (pseudonymisée) | 999 |
| `dim_client` | un client (généralisé) | 999 |
| `dim_merchant` | un commerçant | 693 |

Intégrité vérifiée : **0** fait sans date, sans carte, sans client ou sans commerçant [P13].

### 6.2 Cube OLAP : `GROUP BY CUBE`
`cube_fraude` agrège en une seule requête toutes les combinaisons de **catégorie × tranche d'âge × période de la journée** (2³ = 8 niveaux, distingués par `GROUPING_ID`) : 468 lignes. Enseignements [P13] :
- taux de fraude global : **0,521 %** (9 662 fraudes) ;
- la **nuit** concentre la fraude : 1,498 % contre environ 0,1 % le matin, l'après-midi et le soir. 86 % des fraudes (8 316 sur 9 662) ont lieu la nuit ;
- les plus de 56 ans sont plus touchés (0,67 % et 0,656 %) que les 36-55 ans (0,39-0,42 %) ;
- le croisement le plus risqué est « achats en ligne (`shopping_net`) × nuit » : 4,239 %.

### 6.3 KPI journaliers et agrégats
`kpi_daily` (transactions, fraudes, taux, montants, panier moyen, cartes actives, alertes), `agg_categorie`, `agg_etat`, `agg_heatmap` (jour × heure) alimentent les tableaux de bord.

---

## 7. Machine learning : features, modèles, MLflow

### 7.1 Features sans fuite d'information
Pour chaque transaction, nous calculons des indicateurs sur le **passé** de la carte uniquement (fenêtres Spark ordonnées par le temps) :
- montant, log du montant, **rapport au montant moyen passé de la carte** ;
- nombre de transactions et montant cumulé sur 1 h et 24 h ;
- temps écoulé depuis la transaction précédente ;
- distance domicile ↔ commerçant (Haversine) ;
- heure, jour de la semaine, indicateur de nuit, population de la ville ;
- catégorie, tranche d'âge, genre (encodage one-hot).

Le pouvoir discriminant est net : le rapport au montant moyen vaut en moyenne 7,07 pour les fraudes contre 0,98 pour les transactions normales [P14].

**Cohérence entraînement / temps réel** : une seule fonction (`compute_features`) sert aux deux. En flux, elle reçoit l'historique récent (24 h) et un résumé du passé ancien (somme, nombre, dernière date par carte), ce qui évite de relire tout l'historique à chaque micro-batch. Nous avons vérifié que les deux méthodes donnent des valeurs **identiques** sur 300 transactions de 254 cartes : 0 différence sur les 12 features [P16].

### 7.2 Protocole d'évaluation
- **Découpage temporel** : apprentissage sur fraudTrain avant le 06/03/2020 (1 037 288 transactions, 5 968 fraudes), validation sur les 20 % les plus récents de fraudTrain (259 387 / 1 538), test sur fraudTest (555 719 / 2 145) [P15]. Un découpage aléatoire mélangerait passé et futur d'une même carte et surestimerait les performances.
- **Déséquilibre** : pondération des classes (`weightCol`) : chaque fraude pèse 86,9, chaque transaction normale 0,503.
- **Métrique principale : AUC-PR** (aire sous la courbe précision-rappel). L'exactitude est trompeuse (99,6 % en prédisant toujours « normal ») et l'AUC-ROC reste flatteuse. Référence : un modèle aléatoire a une AUC-PR ≈ 0,0039.
- **Seuil de décision** choisi sur la validation (maximisation du F1), jamais sur le test.

### 7.3 Résultats

| Modèle | AUC-PR val. | AUC-PR test | AUC-ROC test | Seuil | Précision | Rappel | F1 | Fraudes détectées | Fausses alertes |
|---|---|---|---|---|---|---|---|---|---|
| Régression logistique | 0,4172 | 0,3076 | 0,9863 | 0,96 | 0,361 | 0,709 | 0,478 | 1 520 / 2 145 | 2 692 |
| **Random Forest** | **0,9126** | 0,8736 | 0,9962 | 0,87 | 0,808 | 0,804 | 0,806 | 1 725 / 2 145 | 410 |
| GBT | 0,9085 | 0,8808 | 0,9974 | 0,96 | 0,790 | 0,848 | 0,818 | 1 818 / 2 145 | 483 |

Source : [P15].

**Analyse :**
- La régression logistique illustre le piège de l'AUC-ROC : 0,986 « paraît » excellent, mais elle génère 2 692 fausses alertes pour 1 520 fraudes trouvées (précision 36 %). Un modèle linéaire ne capte pas les interactions (montant élevé **et** nuit **et** achat en ligne).
- Les modèles à base d'arbres sont **225 fois meilleurs qu'un modèle aléatoire** en AUC-PR (≈ 0,87-0,88 contre 0,0039). Le Random Forest détecte 80 % des fraudes avec 81 % d'alertes justifiées.
- **Sélection** : le Random Forest a la meilleure AUC-PR de **validation** (0,9126 contre 0,9085) ; il est promu en production. Sur le test, le GBT est très légèrement meilleur (0,8808 contre 0,8736) ; nous ne changeons pas la décision après avoir vu le test (D37), sinon le test deviendrait une seconde validation et la performance annoncée serait biaisée. L'écart (0,007) est de l'ordre du bruit sur 2 145 fraudes.

### 7.4 MLflow : suivi et registre
Chaque entraînement crée un *run* MLflow par modèle (paramètres, métriques, table des seuils, matrice de confusion, modèle Spark). Le serveur MLflow stocke ses métadonnées dans PostgreSQL et ses artefacts dans MinIO. Le **registre** `fraudstream-detecteur-fraude` donne l'alias `production` au meilleur modèle, avec son seuil en étiquette : version 1 = régression logistique, puis version 2 = Random Forest [P15]. Une nouvelle version n'est promue que si elle bat la version en production.

---

## 8. Scoring et alertes en temps réel

Le job `score.py` charge `models:/fraudstream-detecteur-fraude@production` et produit une alerte si **au moins un** motif est vrai :
- `score_ml` : probabilité de fraude ≥ seuil du modèle ;
- `carte_bloquee` : la carte est bloquée (état issu du CDC) ;
- `depassement_plafond` : montant supérieur au plafond de la carte.

Les alertes sont écrites dans `gold.fraud_alerts` par MERGE (jamais deux alertes pour la même transaction) et publiées dans le topic `fraud.alerts` pour les systèmes consommateurs.

**Scoring batch de fraudTest** [P17] : 36 s, 14 558 alertes ; 2 135 de motif `score_ml` (= 1 725 vraies fraudes + 410 fausses alertes, cohérent avec la matrice de confusion) ; 14 558 messages dans Kafka. Les 12 194 alertes « carte bloquée » viennent de ce qu'en rejeu historique, l'état **actuel** des 22 cartes bloquées s'applique à tout leur historique ; en flux, c'est l'état au moment de la transaction.

**Scoring en flux** [P18] : 600 transactions synthétiques injectées dans Kafka → Bronze → Silver → scoring en Structured Streaming : un micro-batch traité en 39 s, 23 alertes (dont 6 fraudes connues), présentes à la fois dans Delta et dans Kafka (offsets passés de 14 558 à 14 581). Ce test a révélé un défaut : l'ensemble des « nouvelles alertes » était évalué paresseusement **après** le MERGE et paraissait vide, si bien que rien ne partait dans Kafka. Nous l'avons corrigé en matérialisant cet ensemble avant le MERGE.

---

## 9. Orchestration Airflow et rejeu Kappa

### 9.1 DAG quotidien `fraudstream_daily`
Airflow 2.10 (LocalExecutor, un seul conteneur) enchaîne chaque nuit à 2 h :
`controle_flux → bronze → silver_qualite_ge → porte_qualite → gold → features → entrainement → promotion_si_meilleur → scoring_nouvelles_tx → gold_kpi_alertes`.
Les tâches exécutent les **mêmes commandes qu'à la main** dans le conteneur Spark, via l'API Docker. Une seule tâche à la fois (`max_active_tasks=1`) et un seul run à la fois : chaque job Spark utilise jusqu'à 3-4 Go.

Exécutions réelles :
- run du 06/12 : la porte qualité a arrêté la chaîne (§ 5.4, [P19a]) ; après la correction du critère, la chaîne a repris jusqu'à l'entraînement, puis la tâche a été déclarée en échec parce que la connexion de suivi Docker avait été coupée (mise en veille du poste) alors que le job continuait. Nous avons rendu le suivi robuste : en cas de coupure, la tâche interroge l'état de l'exécution jusqu'à son vrai code de sortie.
- run du 11/12 : **10 tâches sur 10 réussies au premier essai, en 24 min** [P19]. L'entraînement (3 modèles et envoi à MLflow) prend 17,5 min ; le Random Forest réentraîné égale exactement la version en production (AUC-PR test 0,8736) : la tâche de promotion ne crée donc pas de nouvelle version (`"promu": false`).

### 9.2 DAG `replay_kappa`
Déclenché à la main avec deux paramètres (suffixe `_v2`, nouvelle règle « montant maximal » = 5 000) : arrêt des flux → remise à zéro des tables et checkpoints `_v2` → rejeu de Bronze **depuis le premier message Kafka** → Silver avec la nouvelle règle → Gold → comparaison v1/v2. Les tables v1 continuent de servir pendant le rejeu.
**Rejeu réel par le DAG `replay_kappa`** [P21] (11/12, paramètres `_v2` et montant maximal 5 000 $), 10,3 min au total, la v1 restant en service :
| Table | v1 | v2 | Écart |
|---|---|---|---|
| bronze.transactions | 1 854 375 | 1 854 375 | 0 |
| bronze.cdc / merchants | 2 058 / 693 | 2 058 / 693 | 0 |
| silver.transactions | 1 854 214 | 1 854 019 | −195 |
| silver.transactions_rejected | 91 | 286 | +195 |
| silver.cartes / clients | 999 / 999 | 999 / 999 | 0 |
| gold.fact_transactions | 1 854 214 | 1 854 019 | −195 |

Enseignements :
- le journal Kafka relu depuis le début redonne **exactement** le même Bronze et les mêmes référentiels CDC : la reconstruction est fiable ;
- la nouvelle règle isole 195 transactions de plus de 5 000 $ (`montant_hors_bornes` : 21 → 216) ;
- le nombre de fraudes est **identique** (9 675) : aucune transaction de plus de 5 000 $ n'est une fraude, la règle ne ferait donc perdre aucun exemple de fraude au modèle. C'est exactement le type d'analyse d'impact que permet la comparaison v1/v2 **avant** de basculer.

---

## 10. Restitution et supervision

### 10.1 Superset
Superset lit une base PostgreSQL de restitution `analytics`, copie des tables Gold agrégées et des alertes pseudonymisées, publiée en fin de chaîne (D39). La connexion utilise un rôle **en lecture seule**. Le tableau de bord « FraudStream — Fraude » (9 graphiques : alertes, taux global, évolution hebdomadaire, catégories, heatmap jour × heure, États, motifs, dernières alertes, comparaison des modèles) est créé par script.
Résultat [P23] : 8 tables publiées (dont 14 581 alertes) ; les 9 graphiques, rejoués par l'API, répondent tous (HTTP 200) avec des valeurs cohérentes avec Gold : taux de fraude global 0,522 %, `shopping_net` catégorie la plus risquée (1,594 %), heatmap de 168 cellules. La connexion est bien `superset_lecture` avec `allow_dml = False`.

### 10.2 Prometheus et Grafana
Spark Structured Streaming garde ses offsets dans son checkpoint et non dans un groupe de consommateurs Kafka : les outils classiques de « consumer lag » ne voient rien. Notre exportateur (D40) compare l'offset de fin de chaque topic avec celui du dernier checkpoint Bronze, et lit les métriques que chaque micro-batch écrit (lignes, quarantaine, latence Kafka → Silver, latence Kafka → alerte, alertes), ainsi que la RAM de chaque conteneur. Grafana affiche un tableau de bord provisionné automatiquement.
Résultat [P24] : cibles Prometheus `up`, retard Spark nul après traitement, compteurs d'alertes cohérents avec Kafka (14 586 messages = 14 581 + 5 du test de bout en bout), RAM des 12 conteneurs en pourcentage de leur limite, et tableau de bord Grafana de 9 panneaux provisionné.

**Latence réelle en flux continu** [P27] : avec les trois requêtes Structured Streaming en même temps (3,2 Go sur les 4 du conteneur Spark), une transaction frauduleuse produit son alerte dans Kafka en **2 à 2,5 minutes**. Environ 1 minute pour aller de Kafka à Silver (deux déclencheurs de 15 s, Great Expectations, MERGE), environ 1 minute de scoring, car chaque micro-batch relit l'historique de la carte pour calculer les features sans fuite. C'est suffisant pour bloquer une carte après une rafale, pas pour refuser l'autorisation en ligne. La piste d'amélioration est une table « profil de carte » maintenue en état par le flux, qui éviterait de relire l'historique.

---

## 11. Gouvernance et conformité RGPD

### 11.1 Catalogue et lignage
OpenMetadata demandait 4 conteneurs et 4 à 6 Go de RAM, ce qui est incompatible avec notre poste (D38). Nous avons opté pour un **catalogue « as code »** (`governance/catalogue/catalogue.yaml`) : pour chacune des 23 tables, le propriétaire, le niveau de confidentialité (C3 en clair, C2 pseudonymisé, C1 agrégé), les sources (lignage) et une étiquette par colonne (`PII.direct`, `PII.indirect`, `PII.financier`, `PII.localisation`, `pseudonymise`, `technique`). Le job `build_catalogue.py` **confronte ce catalogue aux schémas Delta réels** et échoue si une colonne n'est pas documentée ou si une donnée nominative apparaît hors de Bronze. Il génère aussi la documentation et le graphe de lignage.
Résultat [P22] : 23 tables et 234 colonnes, toutes documentées ; `PII.direct` présente uniquement en Bronze (3 colonnes) ; 39 arêtes de lignage. Un **test négatif** (une colonne retirée, `card_hash` déclarée nominative) est bien détecté : 2 écarts, code de sortie 1.

### 11.2 Rôles et droits d'accès
Le contrôle d'accès est appliqué dans les outils, pas seulement documenté. Tests réels avec les identifiants de chaque rôle [P20] :

| Rôle | Gold | Silver | Bronze | Écriture |
|---|---|---|---|---|
| analyste-bi | lecture | **refusé** | **refusé** | **refusé** |
| data-scientist | lecture | lecture | **refusé** | **refusé** (sauf artefacts MLflow) |
| svc-ingestion | lecture/écriture | lecture/écriture | lecture/écriture | autorisé |

Le rôle PostgreSQL `superset_lecture` peut lire `analytics` mais ne peut ni créer de table, ni se connecter à la base source `bank` [P20].

### 11.3 Registre RGPD et droit à l'effacement
Le registre (`governance/rgpd/registre.md`) décrit les finalités, la base légale (intérêt légitime : prévention de la fraude), la classification des données, les durées de conservation, les mesures de sécurité et l'exercice des droits. Le script `erase_client.py` applique le **droit à l'effacement** sur la source PostgreSQL et sur toutes les tables Delta (Bronze, Silver, Gold, features, alertes, quarantaine). L'option `--vacuum` supprime physiquement les anciennes versions, et une trace d'audit est écrite sans aucune donnée personnelle.
**Limite assumée** : Kafka ne permet pas d'effacer un message isolé. En production, nous chiffrerions les champs personnels avec une clé par client (crypto-shredding) dès le producteur.
Résultat [P26], sur un client de test qui avait traversé toute la chaîne [P25] :
- **35 lignes** effacées dans 10 tables Delta, plus la carte et le client dans PostgreSQL ;
- après VACUUM, la version précédant l'effacement n'est **plus lisible**, même par time travel ;
- simulation finale : 0 ligne partout ; journal d'audit sans aucune donnée personnelle.

Deux enseignements :
- les événements CDC de suppression contiennent l'image « avant » du client et réalimentent Bronze, d'où une **seconde passe** ;
- un DELETE dans une table source arrêtait les flux Delta en aval, d'où l'option `skipChangeCommits` (D42).

---

## 12. Contraintes d'exploitation : RAM, disque, sécurité

- **RAM** : chaque service a une limite (`mem_limit`) et appartient à un profil (`core`, `spark`, `mlops`, `viz`) ; on ne démarre que ce qui sert. Le profil `core` consomme environ 1,4 Go [P08]. Pendant l'entraînement, Spark utilise jusqu'à 3,9 Go sur 4. Aucune politique `restart:` n'est définie.
- **Disque** : le disque système est descendu à 6,9 Go libres pendant le projet (B01). Nous avons réutilisé l'image Spark pour le serveur MLflow et l'exportateur (pas d'image supplémentaire), supprimé les images inutilisées que nous avions téléchargées, et renoncé à OpenMetadata.
- **Cohabitation** : d'autres projets Docker sont présents sur le poste. Nous n'avons jamais utilisé de commande de nettoyage globale (`prune`) et n'avons agi que sur les ressources du projet `fraudstream`.
- **Secrets** : uniquement dans `.env`, jamais commité ni affiché ; injectés par `docker compose` (`${...}`) ou par le fournisseur de configuration de Kafka Connect.

---

## 13. Difficultés rencontrées et enseignements

| Difficulté | Solution | Enseignement |
|---|---|---|
| Kafka sans volume : historique perdu à chaque arrêt | volume `kafka_data` + preuve de persistance | En Kappa, le journal est la base de données : il doit être persistant |
| Mode ANSI de Spark 4 : une valeur « douze » fait échouer tout le job | `try_cast`, quarantaine | Un pipeline doit isoler les données invalides, pas s'arrêter |
| Watermark sur l'heure métier incompatible avec un rejeu historique parallèle | watermark sur l'heure d'arrivée + MERGE | Le temps métier et le temps de traitement sont deux choses distinctes |
| Serveur MLflow figé à l'envoi des modèles Spark | workers à threads (D34) ; lenteur résiduelle documentée (B02) | Un modèle Spark compte une centaine de petits fichiers |
| Porte qualité trop sensible aux petits batchs | taux pondéré par le volume (D36) | Une règle de qualité doit être statistiquement juste |
| Alertes absentes de Kafka (évaluation paresseuse) | matérialisation avant le MERGE | Avec Spark, un DataFrame est une requête, pas un résultat |
| Topics CDC à 7 jours de rétention | rétention infinie (D33) | Les réglages par défaut des topics créés automatiquement doivent être vérifiés |
| Suivi Airflow coupé par la mise en veille | suivi par interrogation de l'état | L'orchestrateur doit distinguer « job en échec » et « je n'ai plus de nouvelles » |

---

## 14. Bilan et perspectives

### 14.1 Bilan
FraudStream couvre la chaîne complète d'une plateforme Big Data de détection de fraude :
- ingestion temps réel et CDC ;
- lakehouse Delta en trois couches, avec qualité contrôlée et pseudonymisation ;
- modèle décisionnel en étoile et cube OLAP ;
- trois modèles comparés rigoureusement : le Random Forest en production détecte 80 % des fraudes avec 81 % d'alertes justifiées ;
- scoring en flux vers Kafka ;
- orchestration, rejeu Kappa, restitution, supervision et gouvernance.

Le test de bout en bout automatisé passe ses 8 étapes sans échec [P25]. Chaque résultat est prouvé par une sortie de commande conservée.

### 14.2 Limites
- Plateforme mono-machine : pas de haute disponibilité (un seul broker Kafka, Spark en mode local).
- Latence de 2 à 2,5 min en flux continu sur le poste [P27] : suffisant pour bloquer une carte, pas pour refuser l'autorisation.
- Données synthétiques : les performances réelles seraient plus faibles (fraudeurs adaptatifs, labels tardifs).
- Effacement RGPD incomplet dans le journal Kafka (crypto-shredding à mettre en place).
- Pas d'authentification sur Kafka (réseau Docker privé uniquement).

### 14.3 Perspectives
- Déploiement sur Kubernetes (Strimzi pour Kafka, Spark Operator), stockage objet cloud.
- Scoring à faible latence : profil de carte maintenu en état par le flux (plus de relecture de l'historique), modèle exporté (ONNX) servi par une API, pour décider **avant** l'autorisation.
- Suivi de la dérive des données et des performances (labels tardifs), réentraînement déclenché par la dérive.
- Catalogue importé dans OpenMetadata ou DataHub, lignage au niveau des colonnes.
- Alertes Prometheus (Alertmanager) sur le retard de traitement et la latence.

---

## Annexes

### A. Décisions techniques
Voir `docs/DECISIONS.md` (D01 à D40), notamment :
- D11/D12 : rétention infinie et volume Kafka ;
- D17 : image Spark unique (réutilisée par MLflow et l'exportateur) ;
- D18 : watermark sur l'heure d'arrivée ;
- D28/D29 : découpage temporel et pondération ;
- D36 : porte qualité pondérée ;
- D37 : sélection sur la validation ;
- D38 : catalogue « as code » ;
- D39 : base de restitution ;
- D40 : exportateur Prometheus.

### B. Index des preuves
| N° | Contenu |
|---|---|
| 01-03 | Connexion PostgreSQL, CDC Debezium, RAM du profil core |
| 04-10 | Profil du jeu de données, rejeu Kafka, flux continu, MinIO, persistance Kafka, injection d'anomalies |
| 11-12 | Bronze/Silver/Great Expectations, RAM et taille du lakehouse |
| 13-14 | Gold (étoile, cube, KPI), features |
| 15-18 | Comparaison des modèles, équivalence des features, scoring batch et flux |
| 19a | Porte qualité arrêtant la chaîne |
| 19, 21 | Exécution complète du DAG quotidien ; rejeu Kappa v1/v2 |
| 20 | Contrôle d'accès par rôle |
| 22 | Catalogue vérifié (+ test négatif) |
| 23, 24 | Superset ; Prometheus/Grafana |
| 25 | Test de bout en bout (0 échec) |
| 26 | Effacement RGPD |
| 27 | Latence en flux continu |

### C. Lancer la plateforme
Voir `README.md` (lancement par profil) et `docs/demo/scenario_demo.md`.

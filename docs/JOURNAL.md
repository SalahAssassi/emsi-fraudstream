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

## Phase 4 (prévue le 9 déc., réalisée les 6 et 7 déc.) : Gold, features, ML, MLflow, scoring — **Testé**

### Ce qui a été fait
- **Gold** (`gold.py`) : schéma en étoile (`fact_transactions` + 5 dimensions), `cube_fraude` en `GROUP BY CUBE`, `kpi_daily`, agrégats par catégorie, État et heure (preuve 13).
- **Features sans fuite** (`features.py`) : fenêtres par carte limitées au passé ; une seule fonction pour l'entraînement et le scoring (preuve 14) ; équivalence entraînement / temps réel vérifiée : 0 différence (preuve 16).
- **3 modèles** (`train.py`) : LR, RF, GBT avec découpage temporel, pondération des classes, seuil choisi sur la validation (preuve 15).
- **MLflow** : serveur dans notre image Spark, base PostgreSQL `mlflow`, artefacts dans `s3://lakehouse/mlflow` ; registre `fraudstream-detecteur-fraude`, alias `production` = RF version 2.
- **Scoring** (`score.py`) : batch sur fraudTest (14 558 alertes, preuve 17) et flux sur Silver (600 transactions → 23 alertes, preuve 18) → `gold.fraud_alerts` + topic `fraud.alerts`.
- **Notebook** `ml_resultats.ipynb` exécuté (présentation uniquement ; l'entraînement reste dans le script orchestrable).
- **Airflow** : DAG `fraudstream_daily` et `replay_kappa` écrits et chargés sans erreur ; exécution réelle en cours (voir plus bas).

### Résultats clés (preuve 15)
| Modèle | AUC-PR val. | AUC-PR test | Précision | Rappel | F1 |
|---|---|---|---|---|---|
| LR | 0,4172 | 0,3076 | 0,361 | 0,709 | 0,478 |
| **RF (production)** | **0,9126** | 0,8736 | 0,808 | 0,804 | 0,806 |
| GBT | 0,9085 | 0,8808 | 0,790 | 0,848 | 0,818 |

### Commandes clés
```bash
docker compose --profile core --profile spark --profile mlops up -d
docker exec fraudstream-spark-1 spark-submit --driver-memory 3g src/fraudspark/train.py --models lr,rf,gbt --promote if-better
docker exec fraudstream-spark-1 spark-submit src/fraudspark/verify_features.py
docker exec fraudstream-spark-1 spark-submit --driver-memory 3g src/fraudspark/score.py --mode batch --source fraudTest
docker exec fraudstream-spark-1 spark-submit --driver-memory 3g src/fraudspark/score.py --mode stream --trigger once --starting-version 5
```

### Erreurs et solutions
| Problème | Solution |
|---|---|
| Entraînement figé après la LR (`WORKER TIMEOUT` MLflow) | gunicorn `gthread` 8 threads (D34) ; envoi encore lent → B02 |
| `log_model(name=...)` refusé par MLflow 3.1.1 | `artifact_path="model"` |
| Topics CDC à 7 jours de rétention (purge avant la soutenance) | `retention.ms=-1` (D33) |
| 0 alerte envoyée dans Kafka par le flux | anti-jointure matérialisée avant le MERGE |
| `No module named 'pyspark'` dans Jupyter | PYTHONPATH complété dans le Dockerfile |
| Statut `unhealthy` de spark/mlflow | healthcheck hérité désactivé / healthcheck `/health` (D35) |

### Résumé de reprise
- **État :** Gold + features calculées ; RF en production (v2, seuil 0,87) ; 14 581 alertes dans `gold.fraud_alerts` et `fraud.alerts`.
- **Prochaine action :** terminer les preuves Airflow (`fraudstream_daily`, `replay_kappa`), puis phase 5 : Superset (base `analytics` via `publish_analytics.py`), Prometheus + Grafana (`monitoring/exporter.py`).

### Quiz de révision (phase 4)
1. Pourquoi la régression logistique a-t-elle une AUC-ROC de 0,986 mais une AUC-PR de 0,31 ?
2. Pourquoi le RF est-il promu alors que le GBT a une meilleure AUC-PR sur le test ?
3. Comment garantit-on que les features du scoring temps réel sont les mêmes qu'à l'entraînement ?
4. Pourquoi un découpage temporel plutôt qu'aléatoire ?
5. Que charge exactement le job de scoring, et que se passe-t-il quand un nouveau modèle est promu ?

<details><summary>Réponses</summary>

1. L'AUC-ROC intègre les 553 000 vrais négatifs : même 2 692 fausses alertes ne représentent que 0,5 % des normaux. L'AUC-PR regarde la précision sur la classe fraude : seules 36 % des alertes de la LR sont de vraies fraudes.
2. La sélection se fait sur la validation (0,9126 contre 0,9085). Choisir d'après le test en ferait une seconde validation et biaiserait la mesure finale ; l'écart de 0,007 est dans le bruit.
3. Une seule fonction `compute_features` ; le flux lui passe l'historique récent (24 h) et un résumé du passé ancien (somme, nombre, dernière date) ; `verify_features.py` compare les deux méthodes : 0 différence sur 300 transactions.
4. Pour éviter d'apprendre sur le futur d'une carte et de tester sur son passé : un découpage aléatoire surestimerait les performances réelles.
5. `models:/fraudstream-detecteur-fraude@production` et le tag `seuil` de la version ; après promotion, le prochain démarrage du scoring charge le nouveau modèle sans changement de code.
</details>

### Suite de la phase 4 (11/12) — exécutions Airflow réelles
- `fraudstream_daily` : run complet **10/10 tâches réussies en 24 min** (preuve 19), après deux échecs utiles : porte qualité (preuve 19a, D36) et flux de logs Docker coupé par la mise en veille (suivi rendu robuste).
- `replay_kappa` : rejeu de tout le journal Kafka vers `_v2` en 10,3 min ; Bronze et référentiels identiques, +195 transactions en quarantaine avec la règle « > 5 000 $ », **aucune fraude perdue** (preuve 21).

## Phase 5 (prévue le 10/12, réalisée le 11/12) : Superset, Prometheus, Grafana — **Testé**

### Ce qui a été fait
- Base de restitution `analytics` (`publish_analytics.py`) et Superset 4.1 (image + pilote psycopg2, D41) ; tableau de bord de 9 graphiques créé par l'API, chacun rejoué : HTTP 200 (preuve 23).
- Exportateur Prometheus maison (D40) : retard Spark (offsets Kafka vs checkpoint), latences par micro-batch, alertes, RAM par conteneur ; Prometheus + Grafana provisionnés (preuve 24).
- Latence mesurée en flux continu : 2 à 2,5 min (preuve 27).

### Erreurs et solutions
| Problème | Solution |
|---|---|
| Superset s'arrête : `No module named 'psycopg2'` | image dérivée `fraudstream-superset:1.0` (D41) |
| Exportateur : `Permission denied` sur le socket Docker | `entrypoint` direct (le démarrage Jupyter repassait en `jovyan`) |
| Scoring + 1,5 Go → conteneur Spark à 3,97/4 Go | rester à 1 Go par flux pour la démo |

## Phase 6 (prévue le 11/12) : gouvernance et RGPD — **Testé**

### Ce qui a été fait
- Catalogue « as code » vérifié contre Delta : 23 tables, 234 colonnes, test négatif détecté (preuve 22, D38).
- Rôles MinIO (analyste-bi, data-scientist, svc-ingestion) et PostgreSQL (`superset_lecture`) : refus réellement testés (preuve 20).
- Registre RGPD (`governance/rgpd/registre.md`) et effacement d'un client de test sur toutes les couches + VACUUM, en deux passes (preuve 26, D42).
- Test de bout en bout automatisé `scripts/test_bout_en_bout.sh` : 8 étapes, **0 échec** en 251 s (preuve 25).
- Rapport, plan des slides, scénario de démo et fiche de contribution rédigés (`docs/rapport`, `docs/slides`, `docs/demo`, `docs/contribution`).

### Erreurs et solutions
| Problème | Solution |
|---|---|
| Un DELETE dans Bronze/Silver arrêterait les flux Delta en aval | `skipChangeCommits` (D42) |
| Les événements CDC de suppression réintroduisent l'image « avant » du client en Bronze | effacement en deux passes, documenté dans le registre |

### Résumé de reprise
- **État :** toutes les briques testées ; preuves 01 à 27 ; plateforme lançable par profils (`core`, `spark`, `mlops`, `viz`).
- **Prochaine action (12/12) :** captures d'écran pour les slides (liste dans `docs/slides/plan_slides.md`), slides, répétition de la démo avec chronomètre, enregistrement vidéo de secours, fiche de contribution complétée par l'équipe, `.env` avec de vrais secrets.

### Quiz de révision (phases 5-6)
1. Pourquoi le « consumer lag » classique ne voit-il pas le retard d'un job Spark Structured Streaming ?
2. Pourquoi Superset lit-il PostgreSQL et non directement les tables Delta ?
3. Pourquoi l'effacement RGPD demande-t-il deux passes dans notre architecture ?
4. Que garantit `VACUUM` après un `DELETE` Delta, et que perd-on ?
5. Comment prouvez-vous qu'aucune donnée nominative n'atteint Silver ou Gold ?

<details><summary>Réponses</summary>

1. Spark garde ses offsets dans son checkpoint (pour l'exactly-once) et ne les valide pas dans un groupe de consommateurs Kafka : il faut comparer l'offset de fin du topic à celui du dernier fichier `offsets/` du checkpoint.
2. Pas de connecteur Delta natif ; un Spark Thrift Server ou Trino coûterait plusieurs Go de RAM en permanence pour afficher quelques milliers de lignes agrégées.
3. La suppression dans PostgreSQL produit des événements CDC « d » dont l'image « avant » (REPLICA IDENTITY FULL) contient le nom et l'adresse ; Bronze les ingère après la première passe, la seconde les efface.
4. Les anciens fichiers de données sont supprimés physiquement : les lignes effacées ne sont plus lisibles par time travel ; on perd la possibilité de revenir aux versions antérieures.
5. `build_catalogue.py` échoue si une colonne étiquetée `PII.direct` existe hors Bronze (test négatif fait), `inspect_silver.py` et le test de bout en bout vérifient l'absence des colonnes nominatives.
</details>

## Interface Streamlit (26/12) — **Testé**

### Sources repérées avant de coder
- **Existe :** Gold Delta sur MinIO (1 854 214 transactions, 14 585 alertes, étoile, agrégats), résultats Great Expectations et quarantaine (91 lignes), MLflow (3 modèles, Random Forest v2 en production), topics Kafka, catalogue et registre RGPD.
- **En retard :** la base PostgreSQL `analytics` date du 11/12 ; `gold.fact_transactions` aussi, alors que Silver a reçu des lignes le 20/12.
- **Manque :** État et date dans `gold.cube_fraude`, d'où le cube recalculé (D46). Le topic `fraud.alerts` ne conserve plus que 2 messages (rétention de 7 jours) : la page Alertes lit donc `gold.fraud_alerts`.

### Ce qui a été fait
- Application multipage `apps/streamlit/` dans un conteneur léger du profil `viz` (D43 à D47).
- Compte MinIO `restitution` en lecture seule (`governance/minio/restitution.json`, `scripts/setup_roles.sh`).
- Test automatique des 7 pages, avec et sans sources disponibles (preuve 28).

### Erreurs et solutions
| Problème | Solution |
|---|---|
| Mémoire à 575 Mo pendant un cube, limite à 512 Mo | lecture par petits lots et allocateurs qui rendent la mémoire : environ 190 Mo |
| Test des composants en 8 s quand des conteneurs sont arrêtés | `dns_opt` avec un délai d'une seconde : 2 s |
| Page Cube en erreur avec l'axe « Année » | valeurs manquantes entières (`pd.NA`) testées avec `pd.isna` |
| Menu brut quand une sous-page est ouverte en premier après un redémarrage (`st.navigation` pas encore appelé) | multipage natif et menu commun dans `ui.entete()` |
| Page Gouvernance en erreur si le catalogue manque | message « non disponible » |

### Points à connaître
- `gold.kpi_daily` compte 6 transactions de plus que `gold.fact_transactions` (11/12) : ce sont celles du client de test effacé ensuite (preuve 26). Relancer `gold.py` réaligne les deux tables.
- À un score minimal de 0, seules 11,9 % des alertes sont de vraies fraudes : la règle « carte bloquée » en produit la majorité. Au seuil du modèle (0,87), la part monte à 80,8 %.

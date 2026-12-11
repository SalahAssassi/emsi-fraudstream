# 11 — Airflow : orchestration (DAG quotidien et rejeu Kappa)

## 1. En une phrase
Airflow **enchaîne et surveille** les traitements de FraudStream : chaque nuit, le DAG `fraudstream_daily` contrôle les flux, met à jour Bronze/Silver, vérifie la qualité, recalcule Gold et les features, réentraîne les modèles et ne promeut le nouveau que s'il est meilleur ; le DAG `replay_kappa` rejoue tout le journal Kafka dans des tables `_v2` et compare avec la version en service.

## 2. Pourquoi ce choix
- **Airflow** : standard de l'orchestration de données ; DAG écrits en Python (versionnés avec le code), dépendances explicites, reprises (`retries`), historique et logs de chaque exécution, interface web. Alternatives : **cron** (pas de dépendances ni de suivi), **Dagster/Prefect** (modernes, mais moins attendus dans un cursus décisionnel).
- **LocalExecutor** (exigé) : les tâches s'exécutent en sous-processus de l'ordonnanceur, sans Celery ni Redis → un seul conteneur, économe en RAM. Parallélisme limité à 1 tâche par DAG : chaque tâche Spark utilise déjà jusqu'à 3-4 Go.
- **`airflow standalone`** (scheduler + webserver + triggerer dans un conteneur) plutôt que trois conteneurs : même fonctionnement, ~1 Go de RAM au lieu de ~3.
- **Exécution des jobs dans le conteneur Spark existant via l'API Docker** (`docker exec` programmatique, socket Docker monté) plutôt que `SparkSubmitOperator` (il faudrait Spark + Java + tous les JAR dans l'image Airflow) ou `DockerOperator` (un nouveau conteneur et des montages Windows à chaque tâche). Les commandes sont **exactement** celles qu'on lance à la main.
- **Airflow 2.10.5** plutôt que 3.x : version stable et largement documentée ; l'API des DAG utilisée est la même.

## 3. Comment ça marche
Fichiers : `airflow/dags/fraudstream_utils.py`, `airflow/dags/fraudstream_daily.py`, `airflow/dags/replay_kappa.py`, `airflow/start_airflow.sh`, service `airflow` du `docker-compose.yml` (profil `mlops`, port **8081**, base PostgreSQL `airflow`).

`fraudstream_daily` (tous les jours à 2 h, `max_active_runs=1`) :
```
controle_flux -> bronze -> silver_qualite_ge -> porte_qualite -> gold -> features
             -> entrainement -> promotion_si_meilleur -> scoring_nouvelles_tx -> gold_kpi_alertes
```
- `controle_flux` : connecteur Debezium `RUNNING` (API Kafka Connect), offsets des topics (API Kafka UI), conteneur Spark démarré.
- `porte_qualite` (`quality_gate.py`) : **arrête la chaîne** si le taux de quarantaine dépasse 1 % ou si une expectation GE récente a plus de 1 % de valeurs non conformes — on ne publie pas de KPI sur des données douteuses.
- `entrainement` (`train.py --promote never`) puis `promotion_si_meilleur` (`promote.py`) : séparés pour que la décision de promotion soit visible et rejouable seule.

`replay_kappa` (déclenchement manuel, paramètres `suffix=_v2`, `amt_max=5000`) :
```
arret_flux -> nouveau_checkpoint -> rejeu_bronze_depuis_earliest -> rejeu_silver_nouvelle_regle
           -> rejeu_gold -> comparaison_v1_v2
```
La variable `FS_TABLE_SUFFIX=_v2` fait écrire toutes les tables et checkpoints dans des chemins séparés (`s3a://lakehouse/silver/transactions_v2`, …) : la v1 continue de servir pendant le rejeu.

Fonction clé (`fraudstream_utils.spark_submit`) :
```python
exec_id = client.api.exec_create(spark_container, ["spark-submit", "--driver-memory", "2g",
                                 "src/fraudspark/gold.py"], environment={...})
for chunk in client.api.exec_start(exec_id, stream=True): log.info(...)   # logs visibles dans Airflow
if client.api.exec_inspect(exec_id)["ExitCode"] != 0: raise AirflowException(...)  # tâche en échec
```

## 4. Ce que nous avons testé
**DAG `fraudstream_daily`, exécution complète réussie** (preuve 19, run du 11/12) : 10 tâches sur 10 en succès, au premier essai, en 24 min :
| Tâche | Durée |
|---|---|
| controle_flux, bronze, silver_qualite_ge, porte_qualite | 0,0 / 0,5 / 0,5 / 0,3 min |
| gold, features | 1,9 / 1,3 min |
| entrainement (LR + RF + GBT, envoi des modèles à MLflow) | 17,5 min |
| promotion_si_meilleur | 0,1 min — RF réentraîné = production (0,8736) → **pas de nouvelle version** (`"promu": false`) |
| scoring_nouvelles_tx, gold_kpi_alertes | 0,5 / 1,4 min |

**Deux échecs utiles avant cette réussite** :
1. Run du 06/12 : la **porte qualité a arrêté la chaîne** (preuve 19a) à cause du micro-batch d'injection d'anomalies (16,2 % de non-conformité sur 38 lignes) ; critère rendu pondéré par le volume (D36).
2. Même run : tâche `entrainement` déclarée en échec alors que le job continuait — le flux de logs de l'API Docker avait été coupé (mise en veille du poste). Correction : en cas de coupure, la tâche interroge `exec_inspect` jusqu'au vrai code de sortie.

**DAG `replay_kappa`** : voir fiche 12 et preuve 21.

## 5. Explication orale (30-60 s)
« Airflow est le chef d'orchestre. Chaque nuit, le DAG quotidien vérifie que le CDC et Kafka fonctionnent, met à jour les couches Bronze et Silver, puis passe par une porte qualité : si trop de lignes sont en quarantaine, la chaîne s'arrête avant de publier des chiffres faux. Ensuite il recalcule Gold et les features, réentraîne les trois modèles, et ne promeut le nouveau que si son AUC-PR est meilleure. Le second DAG démontre l'architecture Kappa : on rejoue tout le journal Kafka depuis le début avec une nouvelle règle, dans des tables v2, puis on compare avec la v1. »

## 6. Questions possibles
1. **Pourquoi LocalExecutor et pas Celery ?** — Une seule machine : Celery ajouterait un broker (Redis) et des workers pour rien.
2. **Que se passe-t-il si une tâche échoue ?** — Elle est réessayée une fois (`retries=1`), puis le DAG s'arrête : les tâches suivantes ne s'exécutent pas ; on corrige et on relance à partir de la tâche en échec.
3. **Pourquoi monter le socket Docker, n'est-ce pas risqué ?** — C'est un accès puissant (contrôle de Docker) : acceptable en environnement local de démonstration ; en production on utiliserait un cluster Spark (Kubernetes, `SparkKubernetesOperator`) sans socket.
4. **Pourquoi `max_active_runs=1` ?** — Deux chaînes simultanées se disputeraient la RAM et écriraient les mêmes tables.
5. **Quelle différence entre le rejeu Kappa et un batch Lambda ?** — En Lambda, on maintient deux codes (batch et streaming) ; en Kappa, le même code streaming relit le journal depuis le début : une seule logique à maintenir.

## 7. Pièges rencontrés
- Le port 8080 est déjà pris par Kafka UI → Airflow sur 8081.
- Le webserver lance 4 workers gunicorn par défaut → `AIRFLOW__WEBSERVER__WORKERS=1` (RAM).
- Mettre un DAG en marche (`unpause`) déclenche immédiatement le dernier intervalle planifié (`catchup=False` ne rattrape que le plus récent) : penser à le remettre en pause après une démonstration.
- Flux de logs Docker coupé par la mise en veille : suivi robuste par interrogation.
- DAG en pause à la création (`DAGS_ARE_PAUSED_AT_CREATION`) : rien ne se lance tout seul au démarrage de la démo.

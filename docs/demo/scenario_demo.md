# Scénario de démonstration — FraudStream (5 minutes)

> **Latence mesurée** (preuve 27) : 2 à 2,5 min entre l'envoi d'une transaction et l'alerte dans Kafka, avec les 3 flux continus dans les 4 Go du conteneur Spark. La rafale est donc envoyée **dès le début** de la démo, et on revient aux alertes à la fin.
> Commandes validées par le test de bout en bout (preuve 25). Le plan de secours est indispensable : une démo en direct peut échouer pour une raison sans rapport avec le projet (Wi-Fi, mise en veille, RAM).

## Avant la soutenance (T-30 min)
```bash
# 1. Fermer les applications lourdes (navigateur : un seul onglet par interface)
docker compose --profile core --profile spark --profile mlops --profile viz up -d
bash scripts/register_connector.sh
docker stats --no-stream                       # vérifier le budget RAM
# 2. Lancer les traitements en continu (dans 3 terminaux, ou en arrière-plan)
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit --driver-memory 1g --conf spark.ui.enabled=false src/fraudspark/bronze.py --trigger continuous
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit --driver-memory 1g --conf spark.ui.enabled=false src/fraudspark/silver.py --trigger continuous
MSYS_NO_PATHCONV=1 docker exec fraudstream-spark-1 spark-submit --driver-memory 1g --conf spark.ui.enabled=false src/fraudspark/score.py --mode stream   # 3 flux = 3,2 Go sur 4
# 3. Ouvrir les onglets : Kafka UI :8080 · Grafana :3000 · Superset :8088 · MLflow :5000 · Airflow :8081
# 4. Choisir le client de démo (une carte active) :
docker exec fraudstream-postgres-1 sh -c 'psql -U "$POSTGRES_USER" -d bank -c "SELECT client_id, statut, plafond FROM cartes WHERE statut = '"'"'active'"'"' LIMIT 3"' 
```

## Déroulé (5 min)
| Temps | Action | Ce que l'on montre | Phrase clé |
|---|---|---|---|
| 0:00 | `demo_fraude.py --client-id N --scenario rafale` (et `--scenario plafond` sur un 2e client) | 6 achats en ligne nocturnes de 600 à 1 200 $ envoyés | « Un fraudeur vide une carte en ligne, la nuit. On revient voir le résultat dans deux minutes. » |
| 0:20 | Kafka UI → topics | `transactions` (1,85 M+ messages), `cdc.public.cartes`, `fraud.alerts` | « Tout passe par le journal Kafka. » |
| 0:50 | PostgreSQL : `UPDATE cartes SET statut='bloquee' WHERE client_id=M` → Kafka UI `cdc.public.cartes` | événement `u` avec before/after | « La banque bloque une carte : le changement arrive par CDC en une seconde. » |
| 1:20 | MLflow → modèle `fraudstream-detecteur-fraude` | 3 runs comparés, alias `production` sur le Random Forest | « Choisi sur la validation ; AUC-PR 0,87 sur le test. » |
| 1:50 | Grafana | retard Spark, latence Kafka → Silver, RAM par conteneur | « On voit le flux traverser la chaîne. » |
| 2:20 | Superset → tableau de bord | heatmap nuit, catégories, dernières alertes | « Les analystes voient des agrégats, jamais un nom. » |
| 3:00 | Kafka UI → `fraud.alerts` (ou consommateur console) | alertes `score_ml` / `depassement_plafond` de la carte ****XXXX avec le score | « Le modèle en production a reconnu le schéma, en deux minutes sur un portable. » |
| 3:45 | Commande de refus d'accès (analyste-bi lit Bronze) | `AccessDenied` | « Les droits sont appliqués, pas seulement écrits. » |
| 4:15 | Airflow : DAG `fraudstream_daily` (toutes les tâches vertes) et `replay_kappa` | graphe, durées | « Chaque nuit tout est recalculé ; une nouvelle règle = un rejeu du journal. » |
| 5:00 | Fin | | |

Commande de lecture des alertes (secours de l'interface Kafka UI) :
```bash
MSYS_NO_PATHCONV=1 docker exec -e KAFKA_HEAP_OPTS="-Xmx128m" fraudstream-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic fraud.alerts --timeout-ms 20000 --property print.key=false | tail -6
```

## Plan de secours
| Problème | Réaction immédiate |
|---|---|
| Une interface ne répond pas | Basculer sur la capture d'écran correspondante (dossier `docs/slides/captures/`) |
| Aucune alerte après 90 s (flux arrêtés, RAM) | Lancer le scoring en mode ponctuel : `bronze.py --trigger once`, `silver.py --trigger once`, `score.py --mode stream --trigger once` ; sinon montrer la preuve 18 |
| Docker ne démarre pas / PC lent | Présenter la vidéo de la démo enregistrée lors de la répétition, puis les preuves (`docs/preuves/`) |
| Question sur un chiffre | Ouvrir la preuve citée en bas de la slide |
| Mémoire saturée | Arrêter Airflow (`docker stop fraudstream-airflow-1`) : il n'est pas nécessaire pour la démo en direct |

## Après la démo
Remettre la carte de démo à l'état actif : `UPDATE cartes SET statut='active' WHERE client_id=M;`

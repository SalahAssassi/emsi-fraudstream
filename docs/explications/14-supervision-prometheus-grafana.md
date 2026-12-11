# 14 — Supervision : Prometheus et Grafana

## 1. En une phrase
Un exportateur maison expose les métriques de santé du pipeline (retard de traitement Spark par rapport à Kafka, latence de bout en bout, quarantaine, alertes, RAM des conteneurs), **Prometheus** les collecte toutes les 15 s et **Grafana** les affiche dans un tableau de bord provisionné automatiquement.

## 2. Pourquoi ce choix
- **Prometheus + Grafana** (exigés) : standard de la supervision ; modèle « pull », langage PromQL, tableaux de bord as code.
- **Exportateur maison (D40)** plutôt que `kafka-exporter` : Spark Structured Streaming **ne valide pas ses offsets dans un groupe de consommateurs Kafka** ; il les écrit dans son checkpoint. Le « consumer lag » classique ne voit donc rien. Notre exportateur compare l'offset de fin de chaque topic (API Kafka UI) avec l'offset du dernier checkpoint Bronze (fichier `offsets/<n>` dans MinIO).
- **Métriques métier par micro-batch** : Silver et le scoring écrivent un petit JSON par micro-batch (`s3://lakehouse/metrics/<job>/`) : nombre de lignes, quarantaine, latence Kafka → écriture, alertes. Écrire dans MinIO plutôt que pousser vers un Pushgateway : rien de plus à déployer, et ça ne fait jamais échouer le job (`try/except`).

## 3. Comment ça marche
| Métrique | Signification |
|---|---|
| `fraudstream_spark_lag{query,topic}` | messages présents dans Kafka mais pas encore traités par Bronze |
| `fraudstream_kafka_end_offset{topic}` | messages écrits (débit = `rate(...)`) |
| `fraudstream_silver_latency_seconds{stat}` | latence arrivée Kafka → écriture Silver (moyenne, max) du dernier micro-batch |
| `fraudstream_score_latency_seconds` | latence arrivée Kafka → alerte |
| `fraudstream_silver_quarantine_total`, `fraudstream_score_alerts_total` | compteurs qualité et alertes |
| `fraudstream_container_memory_bytes` / `_limit_bytes` | RAM par conteneur FraudStream (API Docker), budget RAM |

Fichiers : `monitoring/exporter.py` (port 9105), `monitoring/prometheus/prometheus.yml`, `monitoring/grafana/provisioning/*` (source de données + fournisseur de tableaux de bord), `monitoring/grafana/dashboards/fraudstream_pipeline.json`.

## 4. Ce que nous avons testé
- **Preuve 24** : cibles Prometheus `fraudstream` et `prometheus` à l'état `up` ; retard Spark = 0 ; offsets par topic ; `fraud.alerts` = 14 586 (= 14 581 + 5 alertes du test de bout en bout) ; RAM de chacun des 12 conteneurs en % de sa limite (MinIO 80,7 %, Kafka 76 %, Airflow 74,5 %…) ; tableau de bord Grafana provisionné (9 panneaux), et requête Grafana → Prometheus qui renvoie bien la valeur.
- **Preuve 27 : latence en mode continu**, avec les 3 flux simultanés (3,2 Go sur 4) : de **2 à 2,5 min** entre l'envoi et l'alerte dans Kafka. Kafka → Silver prend environ 1 min (deux déclencheurs de 15 s, Great Expectations, MERGE) ; le micro-batch de scoring 55 à 76 s, parce qu'il relit l'historique de la carte pour calculer les features sans fuite. Piste : une table « profil carte » maintenue en état par le flux.

## 5. Explication orale (30-60 s)
« Pour savoir si le temps réel est vraiment temps réel, on mesure le retard : combien de messages sont dans Kafka mais pas encore traités par Spark. Comme Spark garde ses offsets dans son checkpoint et pas dans Kafka, les outils standards ne voient rien ; notre exportateur compare les deux. Chaque micro-batch écrit aussi sa latence et ses volumes. Prometheus collecte, Grafana affiche : retard, débit, latence de bout en bout, alertes, et la RAM de chaque conteneur par rapport à sa limite. »

## 6. Questions possibles
1. **Pourquoi le lag Kafka classique ne fonctionne pas avec Spark ?** — Spark gère lui-même ses offsets (checkpoint) pour garantir l'exactly-once ; il ne les committe pas dans un groupe de consommateurs.
2. **Prometheus fonctionne en push ou en pull ?** — Pull : il interroge `/metrics` de chaque cible à intervalle fixe.
3. **Que mesure la latence de bout en bout ?** — L'écart entre l'horodatage Kafka du message et l'instant où la ligne est écrite en Silver (ou l'alerte publiée).
4. **Comment le tableau de bord est-il créé ?** — Provisionné depuis un fichier JSON versionné : il réapparaît à l'identique à chaque démarrage.
5. **Quelle alerte mettriez-vous en production ?** — Retard Spark > 10 000 messages pendant 5 min, latence > 60 s, RAM > 90 % de la limite (Alertmanager).

## 7. Pièges rencontrés
- L'exportateur lit le socket Docker : il tourne en `root`, socket monté en lecture seule. Le script de démarrage de l'image Jupyter repassait l'utilisateur en `jovyan` (`Permission denied` sur le socket) → `entrypoint` direct sur `python exporter.py`.

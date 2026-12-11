# 13 — Superset : restitution décisionnelle

## 1. En une phrase
Apache Superset présente aux analystes les indicateurs de fraude (KPI, catégories, heatmap jour × heure, États, alertes, comparaison des modèles) à partir d'une **copie PostgreSQL des tables Gold** (`analytics`), lue avec un rôle en **lecture seule**.

## 2. Pourquoi ce choix
- **Superset** (exigé) : open source, connecté en SQL, tableaux de bord web, gestion des rôles (Admin / Alpha / Gamma), SQL Lab pour l'exploration.
- **Base `analytics` plutôt que lecture directe de Delta (D39)** : Superset n'a pas de connecteur Delta natif ; il faudrait un Spark Thrift Server (JVM permanente de 2-4 Go, en concurrence avec les jobs) ou Trino (+1 conteneur, ~1-2 Go). Les tables à afficher sont **petites** (agrégats, alertes) : une publication en fin de chaîne (`publish_analytics.py`, tâche du DAG quotidien) suffit. Delta reste la **source de vérité** ; `analytics` est une copie de restitution, recalculée à chaque publication.
- **Rôle `superset_lecture`** : même si un utilisateur Superset écrit du SQL, il ne peut ni modifier les données, ni se connecter à la base source `bank` (PII en clair).

## 3. Comment ça marche
```
Gold (Delta) --publish_analytics.py--> PostgreSQL analytics --(superset_lecture, SELECT)--> Superset
```
- `src/fraudspark/publish_analytics.py` : pour chaque table (kpi_daily, agg_categorie, agg_etat, agg_heatmap, cube_fraude, ml_metrics, fraud_alerts, quality_results) : lecture Delta → DROP/CREATE → `COPY` (rapide). Les tableaux (`motifs`) sont convertis en texte.
- `infra/superset/start_superset.sh` : migration de la base de métadonnées, création de l'admin, `superset init`, gunicorn 1 worker (RAM).
- `infra/superset/setup_dashboards.py` : crée par l'API REST la connexion, les datasets, 9 graphiques et le tableau de bord « FraudStream — Fraude » ; **rejoue chaque graphique** pour prouver qu'il renvoie des données.

## 4. Ce que nous avons testé
Preuve 23 (11/12) :
- `publish_analytics.py` : 8 tables publiées (kpi_daily 732, agg_categorie 14, agg_etat 51, agg_heatmap 168, cube_fraude 481, ml_metrics 7, fraud_alerts 14 581, quality_results 78 lignes) ;
- `setup_dashboards.py` : connexion `superset_lecture @ postgres:5432/analytics` avec `allow_dml = False`, 8 datasets, 9 graphiques rattachés au tableau de bord « FraudStream — Fraude » ;
- **chaque graphique rejoué par l'API** (`/api/v1/chart/<id>/data/`) : HTTP 200 pour les 9, avec des données cohérentes avec Gold (14 581 alertes ; taux de fraude global 0,522 % ; `shopping_net` en tête des catégories avec 1,594 % ; 107 semaines ; heatmap 7 × 24 = 168 cellules).

## 5. Explication orale (30-60 s)
« Les analystes n'accèdent pas au lakehouse : en fin de chaîne, Airflow publie les tables Gold agrégées dans une petite base PostgreSQL de restitution, et Superset la lit avec un compte qui n'a que le droit SELECT. Le tableau de bord montre le taux de fraude, son évolution, les catégories et les heures à risque — la nuit et les achats en ligne ressortent nettement —, les dernières alertes avec leur motif, et la comparaison des trois modèles. Tout est créé par script, donc reproductible. »

## 6. Questions possibles
1. **Pourquoi copier dans PostgreSQL au lieu de lire Delta ?** — Pas de connecteur Delta natif ; un moteur SQL sur Delta coûterait plusieurs Go de RAM en permanence pour quelques milliers de lignes.
2. **La copie n'est-elle pas en retard sur le temps réel ?** — Si : elle est rafraîchie à chaque exécution du DAG. Le suivi temps réel du pipeline est dans Grafana, et les alertes temps réel dans le topic `fraud.alerts`.
3. **Quelles données personnelles voit l'analyste ?** — Aucune donnée directe : PAN masqué, hash de carte, agrégats.
4. **Comment empêchez-vous un analyste de modifier les données ?** — Rôle PostgreSQL `superset_lecture` (SELECT seul) et `allow_dml = False` sur la connexion.
5. **Comment ajouter un graphique ?** — Dans l'interface (rôle Alpha), ou dans `setup_dashboards.py` pour qu'il soit versionné.

## 7. Pièges rencontrés
- L'image officielle 4.1 n'a pas de pilote PostgreSQL : `No module named 'psycopg2'` au démarrage → image dérivée (D41).
- Superset refuse de démarrer sans `SECRET_KEY` : clé passée par `.env` (`SUPERSET_SECRET_KEY`).
- Port 8080 déjà pris (Kafka UI), 8081 (Airflow) : Superset sur 8088.

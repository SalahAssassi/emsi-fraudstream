# 15 — Gouvernance des données et RGPD

## 1. En une phrase
La gouvernance de FraudStream repose sur un **catalogue vérifié automatiquement** (propriétaires, niveaux de confidentialité, étiquettes PII par colonne, lignage), des **rôles d'accès** appliqués dans MinIO et PostgreSQL, un **registre RGPD** et un **script d'effacement** qui supprime un client de toutes les couches.

## 2. Pourquoi ce choix
- **OpenMetadata** (proposé dans le sujet) demande 4 conteneurs (serveur, Elasticsearch/OpenSearch, MySQL/PostgreSQL, ingestion Airflow), ~4 à 6 Go de RAM et plusieurs Go d'images. Notre poste a 12 Go de RAM au total pour Docker et moins de 15 Go de disque libre (B01) ; le sujet impose de ne jamais lancer le profil `gov` en même temps que `spark`.
- **Alternative retenue (D38)** : un catalogue « as code » (`governance/catalogue/catalogue.yaml`), versionné avec le code, et un job Spark (`build_catalogue.py`) qui le **confronte aux schémas Delta réels** et génère la documentation (`catalogue.md`) avec le graphe de lignage. Avantages : zéro conteneur, toujours à jour (le job échoue si une colonne n'est pas documentée), relu en revue de code. Inconvénients : pas d'interface de recherche ni de lignage automatique au niveau colonne ; en production on importerait ce YAML dans OpenMetadata ou DataHub (même modèle : tables, propriétaires, tags, lignage).
- **Rôles dans les outils existants** (MinIO IAM, rôles PostgreSQL) : le contrôle d'accès est appliqué là où sont les données, pas seulement documenté.

## 3. Comment ça marche
| Élément | Fichier | Rôle |
|---|---|---|
| Catalogue | `governance/catalogue/catalogue.yaml` | 23 tables : propriétaire, niveau C1/C2/C3, sources (lignage), étiquettes par colonne |
| Vérification + documentation | `src/fraudspark/build_catalogue.py` → `catalogue.md` | colonnes documentées = colonnes réelles ; aucune `PII.direct` hors Bronze ; sources de lignage existantes |
| Rôles | `governance/roles.md`, `governance/minio/*.json`, `scripts/setup_roles.sh` | politiques S3 par préfixe ; rôle PostgreSQL lecture seule |
| Registre RGPD | `governance/rgpd/registre.md` | finalités, base légale, données, durées, droits |
| Effacement | `src/fraudspark/erase_client.py` | article 17 : source + toutes les tables Delta + VACUUM + audit |

Niveaux : **C3** = PII en clair (Kafka, Bronze, PostgreSQL `bank`) ; **C2** = pseudonymisé (Silver, Gold détaillé, alertes) ; **C1** = agrégé/anonyme (cube, KPI).

## 4. Ce que nous avons testé
**Contrôle d'accès** (preuve 20) — tests réels avec les identifiants de chaque rôle :
| Rôle | gold | silver | bronze | écrire dans gold |
|---|---|---|---|---|
| analyste-bi | lecture autorisée | **refusé** | **refusé** | **refusé** |
| data-scientist | autorisé | autorisé | **refusé** | **refusé** |
| svc-ingestion | autorisé | autorisé | autorisé | autorisé |

PostgreSQL `superset_lecture` : connexion à `analytics` autorisée ; `CREATE TABLE` → `permission denied` ; connexion à `bank` → `permission denied for database "bank"`.

**Catalogue** (preuve 22) : 23 tables, 234 colonnes, toutes documentées ; étiquettes : `PII.direct` × 3 (uniquement en Bronze), `PII.financier` × 12, `PII.indirect` × 18, `PII.localisation` × 7, `pseudonymise` × 12 ; 39 arêtes de lignage. **Test négatif** : une colonne retirée du YAML et `card_hash` étiquetée `PII.direct` → 2 écarts détectés, code de sortie 1.

**Effacement** (preuve 26) sur un client de test qui avait traversé toute la chaîne (preuve 25) :
- **35 lignes Delta** effacées dans 10 tables (Bronze, Silver, Gold, features, alertes), plus 1 carte et 1 client dans PostgreSQL ;
- **VACUUM** : la version précédant le DELETE n'est plus lisible (time travel impossible) ;
- **seconde passe** nécessaire : les événements CDC de suppression contiennent l'image « avant » du client (2 lignes en Bronze) ;
- les flux continuent sans erreur (`skipChangeCommits`, D42) ;
- **journal d'audit sans donnée personnelle** (vérifié) ; simulation finale : 0 ligne partout.

## 5. Explication orale (30-60 s)
« Pour la gouvernance, nous avons classé chaque colonne : en clair dans Bronze, pseudonymisée dans Silver, agrégée dans Gold. Ce classement est un catalogue écrit en YAML et vérifié à chaque exécution contre les vraies tables : si quelqu'un ajoute une colonne sans la documenter, ou laisse passer un nom de client en Silver, le contrôle échoue. Les droits sont appliqués dans MinIO et PostgreSQL : l'analyste BI ne lit que Gold, et nous l'avons testé — l'accès à Bronze est refusé. Enfin, le registre RGPD décrit le traitement, et un script exerce le droit à l'effacement sur toutes les couches, avec une limite que nous assumons : on ne peut pas effacer un message isolé dans le journal Kafka. »

## 6. Questions possibles
1. **Pourquoi pas OpenMetadata ?** — Coût en RAM/disque incompatible avec le poste et la contrainte de ne pas le lancer avec Spark ; notre catalogue YAML couvre les mêmes notions et serait importable.
2. **La pseudonymisation suffit-elle à sortir du RGPD ?** — Non : une donnée pseudonymisée reste personnelle (le sel permet de recalculer) ; seules les données anonymes (agrégats) en sortent.
3. **Comment effacez-vous un client du journal Kafka ?** — Impossible message par message ; en production : crypto-shredding (clé par client détruite) ou pseudonymisation dès le producteur.
4. **Pourquoi un VACUUM après l'effacement ?** — Delta garde les anciennes versions (time travel) : sans VACUUM, les lignes effacées restent lisibles dans les anciens fichiers.
5. **Comment prouvez-vous qu'aucune donnée nominative n'atteint Gold ?** — `build_catalogue.py` échoue si une colonne `PII.direct` existe hors Bronze, et `inspect_silver.py` vérifie l'absence des colonnes nominatives.

## 7. Pièges rencontrés
- Un DELETE dans Bronze ou Silver arrêtait les flux Delta en aval (« data update detected ») → `skipChangeCommits` (D42).
- Les événements CDC de suppression réintroduisent l'image « avant » du client dans Bronze → effacement en deux passes.
- La quarantaine ne contient que le PAN masqué : impossible d'y retrouver un client par son numéro de carte → rattachement par `trans_num` via Bronze dans `erase_client.py`.
- `REVOKE CONNECT ... FROM PUBLIC` : sans effet sur le superutilisateur (Debezium, Airflow, MLflow continuent de fonctionner), mais bloque bien les rôles applicatifs.

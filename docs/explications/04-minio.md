# 04 — MinIO (stockage objet du lakehouse)

## 1. En une phrase
MinIO est notre **« S3 local »** : c'est là que Spark écrira les tables Delta Lake Bronze, Silver et Gold, dans le bucket `lakehouse` (`s3a://lakehouse/bronze/...`, etc.).

## 2. Pourquoi ce choix
- Un lakehouse sépare **calcul** (Spark) et **stockage** (objet). En entreprise, ce stockage est Amazon S3, Azure Data Lake ou GCS. MinIO implémente la **même API S3** : notre code Spark (`s3a://`) fonctionnerait tel quel sur AWS.
- **Alternative écartée : HDFS** — nécessite NameNode + DataNode (plusieurs JVM, beaucoup de RAM) et n'est plus la cible des architectures cloud modernes.
- **Alternative écartée : disque local / volume Docker** — pas de séparation calcul/stockage, pas de gestion des droits par bucket (utile pour la gouvernance : rôles d'accès MinIO).
- **Image : `bitnamilegacy/minio:2025.4.22`.** Les images officielles `minio/minio` ne sont plus téléchargeables (Docker Hub : *pull access denied* ; quay.io : *401*). Nous avons utilisé la reconstruction Bitnami archivée, version fixée, qui embarque le binaire MinIO officiel (`minio version 2025-04-22T22-12-26Z`) et le client `mc`. Voir `DECISIONS.md` D10.

## 3. Comment ça marche
- `docker-compose.yml`, service `minio` : port **9000** (API S3), **9001** (console web http://localhost:9001), volume `minio_data`, `mem_limit: 512m`.
- `MINIO_DEFAULT_BUCKETS: lakehouse` : la variante Bitnami crée le bucket au démarrage, pas besoin de conteneur d'initialisation.
- Identifiants : `${MINIO_ROOT_USER:-fraudstream}` / `${MINIO_ROOT_PASSWORD:-...}` — surchargables dans `.env` (voir `.env.example`).
- Organisation prévue : `s3a://lakehouse/bronze/`, `silver/`, `gold/`, `checkpoints/`.

## 4. Ce que nous avons testé
- Conteneur `healthy`, bucket `lakehouse` présent, serveur en ligne : `docs/preuves/07_minio_bucket.txt`.
- RAM : ~227 Mo / 512 Mo (`docs/preuves/08_docker_stats_core_minio.txt`).
- L'écriture Delta par Spark sera testée en phase 3 (8 décembre).

## 5. Explication orale (30-60 s)
« Toutes nos tables Delta sont stockées dans MinIO, un stockage objet compatible avec Amazon S3. C'est l'équivalent local d'un data lake cloud : Spark y lit et écrit avec le protocole s3a, exactement comme sur AWS. Séparer le stockage du calcul permet d'arrêter Spark sans perdre les données et de gérer les droits par bucket. Les images officielles MinIO n'étant plus publiées, nous avons utilisé une image archivée avec une version fixée. »

## 6. Questions possibles
1. **Pourquoi pas HDFS ?** — Trop lourd pour notre budget RAM, et les lakehouses modernes reposent sur du stockage objet S3.
2. **Qu'est-ce que `s3a://` ?** — Le connecteur Hadoop pour S3, utilisé par Spark pour lire/écrire dans un stockage compatible S3.
3. **Delta Lake sur S3, quelles garanties ?** — Delta ajoute un journal de transactions (`_delta_log`) au-dessus des fichiers Parquet : transactions ACID, versions (time travel), `MERGE`, `DELETE`.
4. **Pourquoi une image non officielle ?** — Les images officielles ne sont plus distribuées ; nous avons fixé une version précise et vérifié que le binaire est bien MinIO officiel (sortie de `minio --version`).
5. **Comment gérer les droits ?** — Utilisateurs et politiques MinIO (`mc admin user` / `mc admin policy`) : par exemple un rôle « analyste » en lecture seule sur `gold/` (phase gouvernance).

## 7. Pièges rencontrés
- `minio/minio` et `quay.io/minio/minio` refusés (3 tentatives) → `bitnamilegacy/minio`. Nous avons supprimé les images d'essai inutiles que nous venions de télécharger (aucune image d'un autre projet touchée).
- Avec Bitnami, le dossier de données est `/bitnami/minio/data` (et non `/data`).

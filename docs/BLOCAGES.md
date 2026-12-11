# Blocages — FraudStream

Problèmes non résolus après 3 tentatives, et contournement adopté.

## B01 — Espace disque C: critique (6,9 Go libres le 06/12 à 20 h 45) — **action de l'équipe requise**

**Constat.** Le disque virtuel de Docker (`%LOCALAPPDATA%\Docker\wsl\disk\docker_data.vhdx`) fait 32 Go et ne rétrécit jamais seul. La construction de l'image Spark (base `pyspark-notebook` réutilisée) et les données du lakehouse l'ont fait grossir : C: est passé d'environ 24 Go à 6,9 Go libres. `docker system df` : images 16,4 Go (tous projets), cache de build 10,6 Go (dont 3,5 Go récupérables, **tous projets confondus**), volumes 5,8 Go.

**Tentatives (sans succès) :** suppression ciblée de nos seules entrées de cache de build avec `docker builder prune --filter id=<id>` (4 identifiants, 0 o libéré). Nous n'avons PAS lancé de nettoyage global : cela toucherait aux autres projets (règle de sécurité n° 1).

**Contournement.** Nous continuons en minimisant l'usage disque : réutilisation de notre image Spark pour MLflow, pas d'OpenMetadata (trop volumineux, alternative documentée), suivi de `df -h` à chaque phase.

**Actions possibles (à décider par l'équipe, elles concernent toute la machine) :**
1. Libérer de l'espace sur C: hors Docker (Téléchargements, corbeille, `cleanmgr`).
2. `docker builder prune` (cache de build de **tous** les projets, ~3,5 Go récupérables, sans perte de données : les images restent).
3. Compacter le disque virtuel : arrêter Docker Desktop, `wsl --shutdown`, puis dans un PowerShell administrateur : `Optimize-VHD -Path "$env:LOCALAPPDATA\Docker\wsl\disk\docker_data.vhdx" -Mode Full` (nécessite Hyper-V), ou via `diskpart` (`select vdisk file=...`, `compact vdisk`).

## B02 — 07/12 : envoi lent des modèles Spark vers MLflow (contourné, non bloquant)
- **Symptôme** : au premier essai, l'entraînement s'est figé après l'enregistrement du modèle LR (`WORKER TIMEOUT` côté serveur MLflow). Après le passage du serveur en `gthread` (D34), plus de blocage, mais l'envoi d'un modèle Spark (une centaine de petits fichiers : `_SUCCESS`, `.crc`, parquet) prend environ 5 minutes, par paquets de 4 fichiers toutes les 30 s.
- **Diagnostic** : un `put_object` seul vers MinIO prend 0,01-0,02 s ; un arbre de 32 fichiers type « modèle Spark » prend 276 s via le proxy MLflow, et reste lent en envoi direct S3. Les journaux MLflow montrent `urllib3 ... Failed to parse headers (MissingHeaderBodySeparatorDefect)` avec une seconde réponse `HTTP/1.1 200 OK` dans les données non lues : piste d'une incompatibilité entre l'en-tête `Expect: 100-continue` de botocore 1.35, urllib3 2.5 et MinIO, qui désynchronise une connexion réutilisée jusqu'au délai d'attente.
- **Décision** : non bloquant (l'entraînement complet aboutit, preuve 15) ; on accepte ~5 min par modèle dans le DAG nocturne. Piste de correction ultérieure : mettre à jour boto3/botocore dans l'image ou enregistrer le modèle en un seul fichier archive.

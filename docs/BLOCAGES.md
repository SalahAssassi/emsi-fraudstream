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

# 02 — PostgreSQL (base source « bank »)

## 1. En une phrase
PostgreSQL simule le **système d'information de la banque** : il contient les référentiels `clients` et `cartes` (plafond, statut), dont chaque modification est capturée en temps réel par Debezium.

## 2. Pourquoi ce choix
- Le cahier des charges demande une **source CDC** (Change Data Capture). PostgreSQL est la base relationnelle open source la plus répandue et Debezium la supporte nativement via le décodage logique (`pgoutput`, intégré, aucun plugin à installer).
- **Alternative écartée : MySQL** (binlog). Fonctionne aussi, mais nous avions déjà l'image `postgres:16` et PostgreSQL est plus courant en contexte bancaire open source.
- **Alternative écartée : extraire périodiquement par requête `SELECT` (polling)** : on raterait les états intermédiaires (une carte bloquée puis débloquée entre deux extractions) et on chargerait la base. Le CDC lit le journal de transactions (WAL), sans requête sur les tables.

## 3. Comment ça marche
- `docker-compose.yml`, service `postgres` : port Windows **5436** (le 5432 est déjà pris par un PostgreSQL 18 installé sur Windows).
- `wal_level=logical` : le WAL contient assez d'informations pour reconstituer chaque ligne modifiée → indispensable pour Debezium. `max_replication_slots=4` / `max_wal_senders=4` : Debezium utilise un **slot de réplication** (`fraudstream_slot`) qui mémorise jusqu'où il a lu.
- `infra/postgres/init.sql` : exécuté au **premier** démarrage uniquement (volume vide). Tables :
  - `clients` (identité, adresse, `dob`, coordonnées…) ;
  - `cartes` (`cc_num` en **VARCHAR** — jamais en nombre : un numéro de carte n'est pas une quantité, et les zéros de tête seraient perdus —, `plafond`, `statut` contrôlé par `CHECK`).
  - `REPLICA IDENTITY FULL` : lors d'un `UPDATE`, PostgreSQL écrit dans le WAL l'**ancienne ligne complète**, donc Debezium peut publier `before` *et* `after` (ex. plafond 5000 → 8000).
- Secrets : `${POSTGRES_USER}` etc. viennent de `.env` (non versionné), modèle dans `.env.example`.

## 4. Ce que nous avons testé
- Connexion par le réseau Docker, `wal_level = logical`, tables présentes : `docs/preuves/01_postgres_connexion.txt`.
- RAM : ~46 Mo / 512 Mo (`docs/preuves/03_docker_stats_core.txt`).

## 5. Explication orale (30-60 s)
« PostgreSQL joue le rôle de la base de la banque : les clients et leurs cartes, avec un plafond et un statut. Quand un conseiller bloque une carte, c'est un UPDATE dans cette base. Nous avons activé le WAL en mode logique : chaque modification est écrite dans un journal que Debezium lit ensuite pour l'envoyer dans Kafka. Ainsi le moteur de fraude sait en quelques secondes qu'une carte est bloquée, sans interroger la base. »

## 6. Questions possibles
1. **Pourquoi `wal_level=logical` ?** — Le niveau par défaut (`replica`) ne permet que la réplication physique ; le niveau logique permet de décoder les changements ligne par ligne.
2. **Pourquoi `cc_num` en texte ?** — Ce n'est pas un nombre qu'on additionne ; en numérique, on perd les zéros de tête et on risque des arrondis sur 16-19 chiffres.
3. **À quoi sert `REPLICA IDENTITY FULL` ?** — À avoir l'état « avant » complet dans les événements UPDATE/DELETE, pour l'audit et pour le droit à l'effacement.
4. **Que se passe-t-il si Debezium est arrêté longtemps ?** — Le slot de réplication retient le WAL, qui grossit sur disque. Il faut surveiller ou supprimer le slot.
5. **Pourquoi le port 5436 ?** — Le 5432 est occupé par un autre PostgreSQL sur la machine hôte ; seul le port côté Windows change, en interne c'est toujours 5432.

## 7. Pièges rencontrés
- `init.sql` ne s'exécute qu'avec un volume vide : toute modification du schéma demande soit un `ALTER` manuel, soit `docker compose --profile core down -v` (acceptable tant que la base n'a pas de données utiles). Nous avons appliqué `REPLICA IDENTITY FULL` par `ALTER` en direct **et** ajouté la ligne à `init.sql` pour les prochaines installations.
- Le mot de passe de `.env` aurait pu avoir changé après création du volume (PostgreSQL ne relit pas `POSTGRES_PASSWORD` si la base existe). Vérification faite : la connexion fonctionne.

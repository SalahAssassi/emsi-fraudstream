# 01 — Kafka (mode KRaft)

## 1. En une phrase
Kafka est le **journal d'événements central** de FraudStream : toutes les données (transactions, changements CDC de la base, alertes) y transitent, et c'est lui qui rend l'architecture Kappa possible, car on peut **relire** l'historique à tout moment.

## 2. Pourquoi ce choix
- **Kafka plutôt qu'une file classique (RabbitMQ)** : RabbitMQ supprime un message une fois consommé. Kafka le **conserve** (ici 7 jours, `KAFKA_LOG_RETENTION_HOURS: 168`). Or l'architecture Kappa repose sur le **rejeu** : pour recalculer Silver/Gold avec une nouvelle logique, on relit le topic depuis `earliest`. Sans rétention, pas de Kappa.
- **KRaft plutôt que ZooKeeper** : depuis Kafka 3.3, KRaft est prêt pour la production et ZooKeeper est supprimé dans Kafka 4.0. Avec KRaft, Kafka gère lui-même ses métadonnées (protocole Raft) : **un conteneur au lieu de deux**, donc moins de RAM (important avec notre budget de ~11,7 Go) et moins de pannes possibles.
- **Image `apache/kafka:3.8.0`** (officielle Apache) plutôt que Confluent ou Bitnami : plus légère (594 Mo), version fixée.

## 3. Comment ça marche
Fichier : `docker-compose.yml`, service `kafka`.

```yaml
KAFKA_PROCESS_ROLES: broker,controller        # un seul nœud joue les deux rôles
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093  # le "quorum" Raft = ce seul nœud
KAFKA_LISTENERS: INTERNAL://:9092,EXTERNAL://:29092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://localhost:29092
```
**Le point clé : les deux listeners.** Un client Kafka se connecte d'abord, puis le broker lui répond « pour la suite, contacte-moi à telle adresse » (*advertised listener*).
- Les conteneurs (Spark, Debezium) sont dans le réseau Docker : ils doivent recevoir `kafka:9092`.
- Le générateur Python tourne sur Windows : `kafka` n'y existe pas comme nom, il doit recevoir `localhost:29092`.
D'où deux listeners, chacun annonçant l'adresse adaptée.

Autres réglages : facteurs de réplication à 1 (un seul broker), 3 partitions par défaut (parallélisme pour Spark ; la clé `cc_num` garantit que toutes les transactions d'une carte restent **ordonnées** dans la même partition), heap limité à 512 Mo et `mem_limit: 1g`.

## 4. Ce que nous avons testé
- Création de topic, production et consommation depuis le conteneur et depuis Windows (commit `4634c3e`).
- Kafka sert de support à Debezium : voir `docs/preuves/02_debezium_update_cartes.txt` (topics `cdc.public.*` créés et lus).
- RAM mesurée : ~286 Mo / 1 Go (`docs/preuves/03_docker_stats_core.txt`).

## 5. Explication orale (30-60 s)
« Kafka, c'est le cœur de notre plateforme : un journal où chaque événement est écrit dans l'ordre et conservé sept jours. Les transactions et les modifications de la base clients y arrivent, et Spark les lit en continu. Comme les messages ne sont pas effacés après lecture, on peut tout relire depuis le début : c'est ce qui permet l'architecture Kappa, où un seul pipeline de streaming sert aussi au retraitement. Nous l'utilisons en mode KRaft, sans ZooKeeper, ce qui économise un conteneur et correspond à l'avenir de Kafka. »

## 6. Questions possibles
1. **Pourquoi deux ports, 9092 et 29092 ?** — Parce que le broker annonce son adresse au client : les conteneurs doivent recevoir `kafka:9092`, Windows doit recevoir `localhost:29092`.
2. **Qu'est-ce que KRaft ?** — Le mode où Kafka stocke ses métadonnées lui-même grâce au protocole de consensus Raft, sans ZooKeeper.
3. **Pourquoi la clé = `cc_num` ?** — Kafka garantit l'ordre uniquement dans une partition ; avec la carte comme clé, toutes les transactions d'une carte sont ordonnées, ce qui est indispensable pour les features « temps depuis la transaction précédente ».
4. **Que se passe-t-il si le broker tombe ?** — Avec un seul broker, le service s'arrête, mais les données sont sur disque et les consommateurs reprennent à leur offset. En production : 3 brokers et réplication 3.
5. **Différence avec RabbitMQ ?** — RabbitMQ est une file : message consommé = supprimé. Kafka est un journal : on lit par offset et on peut relire.

## 7. Pièges rencontrés
- **OOM (code 137)** : chaque outil CLI Kafka lancé dans le conteneur démarre une JVM avec le heap par défaut du broker → dépassement de `mem_limit`. Solution : `docker exec -e KAFKA_HEAP_OPTS="-Xmx128m" ...` pour chaque outil.
- **Git Bash convertit les chemins** (`/opt/kafka/...` devient `C:/Program Files/Git/opt/...`). Solution : préfixer par `MSYS_NO_PATHCONV=1`.

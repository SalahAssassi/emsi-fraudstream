# 03 — Kafka Connect + Debezium (CDC)

## 1. En une phrase
Debezium, qui tourne dans Kafka Connect, **lit le journal de transactions de PostgreSQL** et publie chaque INSERT/UPDATE/DELETE des tables `clients` et `cartes` dans les topics `cdc.public.clients` et `cdc.public.cartes`.

## 2. Pourquoi ce choix
- **Debezium** est la référence open source du CDC « log-based » : pas de requêtes sur les tables, pas de colonne `last_modified` à maintenir, aucun changement manqué, ordre garanti.
- **Kafka Connect** : framework standard pour brancher des sources/destinations à Kafka par simple configuration JSON (pas de code), avec gestion des offsets et reprise après panne.
- **Alternatives écartées** : polling SQL (rate les états intermédiaires, charge la base) ; triggers SQL écrivant dans une table d'audit (intrusif dans la base source).
- **Image `quay.io/debezium/connect:2.7`** : déjà présente sur la machine (économie de disque), Debezium 2.7.4 sur Kafka Connect 3.7, compatible avec notre broker 3.8.

## 3. Comment ça marche
Chemin : `UPDATE cartes` → WAL PostgreSQL → slot `fraudstream_slot` / publication `fraudstream_pub` → Debezium → topic `cdc.public.cartes` (clé = `{"card_id":…}`).

Fichiers :
- `docker-compose.yml`, service `connect` (port 8083, `mem_limit: 1g`, heap 512 Mo) et `kafka-ui` (port 8080, pour visualiser).
- `infra/debezium/postgres-connector.json` : configuration du connecteur.
- `scripts/register_connector.sh` : enregistre le connecteur via l'API REST (`PUT /connectors/pg-bank-cdc/config`, idempotent).

Lignes importantes du connecteur :
```json
"database.password": "${env:POSTGRES_PASSWORD}",   // résolu dans le conteneur, jamais en clair dans Git
"topic.prefix": "cdc",                              // topics = cdc.<schéma>.<table>
"plugin.name": "pgoutput",                          // décodeur logique natif de PostgreSQL
"publication.autocreate.mode": "filtered",          // publication limitée aux 2 tables
"snapshot.mode": "initial",                         // au 1er démarrage : copie de l'existant, puis le flux
"decimal.handling.mode": "string",                  // plafond "8000.00" lisible (sinon octets base64)
"value.converter.schemas.enable": "false"           // JSON simple, plus facile à parser dans Spark
```
La résolution de `${env:...}` est activée côté worker par `CONNECT_CONFIG_PROVIDERS=env` et la classe `EnvVarConfigProvider` (Kafka ≥ 3.5).

Format d'un message (enveloppe Debezium) : `before` (état avant), `after` (état après), `op` (`c` création, `u` mise à jour, `d` suppression, `r` lecture de snapshot), `source` (base, table, LSN, transaction), `ts_ms`.

## 4. Ce que nous avons testé
**Critère d'acceptation du 6 décembre : un UPDATE sur `cartes` apparaît dans `cdc.public.cartes` → validé.**
Preuve : `docs/preuves/02_debezium_update_cartes.txt`. On y voit :
- le connecteur et sa tâche en état `RUNNING` ;
- un message `op:"c"` (insertion de la carte de test, plafond `5000.00`, statut `active`) ;
- un message `op:"u"` avec `before.plafond = "5000.00"`, `before.statut = "active"` et `after.plafond = "8000.00"`, `after.statut = "bloquee"`.
Les lignes de test ont ensuite été supprimées (ce qui produit des événements `op:"d"`, normal).

## 5. Explication orale (30-60 s)
« Pour que le moteur de fraude connaisse l'état des cartes en temps réel, nous utilisons le Change Data Capture avec Debezium. Au lieu d'interroger la base régulièrement, Debezium lit le journal de transactions de PostgreSQL, comme le ferait un réplica. Chaque fois qu'une carte est bloquée ou que son plafond change, un événement arrive dans Kafka avec l'état avant et l'état après. Par exemple, dans notre test, on voit le plafond passer de 5000 à 8000 et le statut passer à bloquée. C'est de la pure configuration : un fichier JSON envoyé à l'API de Kafka Connect. »

## 6. Questions possibles
1. **Différence entre CDC log-based et polling ?** — Le log-based lit le WAL : aucun changement manqué, ordre garanti, pas de charge sur les tables. Le polling ne voit que l'état au moment de la requête.
2. **Que signifie `op: r` ?** — Lecture lors du snapshot initial : Debezium copie d'abord les lignes existantes, puis enchaîne sur le flux.
3. **Si Kafka Connect redémarre, perd-on des événements ?** — Non : Connect stocke la position (LSN) dans le topic `_connect_offsets`, et le slot PostgreSQL conserve le WAL non lu.
4. **Comment protégez-vous le mot de passe ?** — Il n'est que dans `.env` (non versionné) ; le JSON contient `${env:POSTGRES_PASSWORD}` résolu à l'exécution par le config provider de Kafka Connect.
5. **Pourquoi désactiver les schémas JSON ?** — Avec schémas, chaque message embarque sa description complète (très verbeux). Sans Schema Registry, nous préférons un JSON simple et définissons le schéma côté Spark (Silver).

## 7. Pièges rencontrés
- Topics `cdc.public.*` inexistants tant qu'aucune ligne n'a changé (base vide → snapshot vide). Normal : ils apparaissent au premier événement.
- Logs `NOT_COORDINATOR` au démarrage de Connect : le broker élit le coordinateur de groupe ; disparaît en quelques secondes, sans conséquence.
- Les colonnes `NUMERIC` sortent par défaut en base64 (type `Decimal` de Connect) → `decimal.handling.mode=string`.
- Sans `REPLICA IDENTITY FULL`, `before` serait `null` pour les UPDATE.

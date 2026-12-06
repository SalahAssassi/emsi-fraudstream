# Journal de bord — FraudStream

## Avant le 6 décembre — Initialisation
- Kafka 3.8.0 en mode KRaft (profil `core`), double listener INTERNAL/EXTERNAL. **Testé** (commit `4634c3e`).
- PostgreSQL 16 (`wal_level=logical`, port 5436), tables `clients` et `cartes` (commit `fedf1c7`).

## 6 décembre — Phase 1 : PostgreSQL + Kafka Connect / Debezium — **Testé**

### Ce qui a été fait
1. Constat : `.gitignore` vide → rempli (`.env`, `data/raw/`, caches…). Aucun secret n'avait été commité (`git ls-files` vérifié).
2. Vérification de la connexion PostgreSQL par le réseau Docker → OK, pas de recréation du volume. Preuve : `preuves/01_postgres_connexion.txt`.
3. Ajout des services `connect` (Debezium 2.7) et `kafka-ui` au profil `core`.
4. Connecteur `pg-bank-cdc` (`infra/debezium/postgres-connector.json`), enregistré par `scripts/register_connector.sh`.
5. `REPLICA IDENTITY FULL` sur les deux tables.
6. Test d'acceptation : INSERT + UPDATE sur `cartes` → événements `c` et `u` dans `cdc.public.cartes`. Preuve : `preuves/02_debezium_update_cartes.txt`.
7. Mesure RAM du profil `core` (~1 Go réel). Preuve : `preuves/03_docker_stats_core.txt`.

### Commandes clés
```bash
docker compose --profile core up -d
bash scripts/register_connector.sh
curl -s http://localhost:8083/connectors/pg-bank-cdc/status
MSYS_NO_PATHCONV=1 docker exec -e KAFKA_HEAP_OPTS="-Xmx128m" fraudstream-kafka-1 \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic cdc.public.cartes --from-beginning --timeout-ms 10000
```

### Erreurs et solutions
| Problème | Solution |
|---|---|
| Git Bash transforme `/opt/kafka/...` en chemin Windows | `MSYS_NO_PATHCONV=1` devant `docker exec` / `docker run` |
| Logs `NOT_COORDINATOR` au démarrage de Connect | Normal, transitoire (élection du coordinateur de groupe) |

### Résumé de reprise
- **État :** profil `core` = Kafka + PostgreSQL + Kafka Connect/Debezium + Kafka UI, opérationnel et testé. Base `bank` vide (lignes de test supprimées).
- **Prochaine action (7 déc.) :** MinIO (profil `core`, bucket `lakehouse`), script de seed des 1 000 clients/cartes du dataset, simulateur d'UPDATE, générateur Python de transactions vers le topic `transactions` (clé `cc_num`, `flush()`).

### Quiz de révision (6 déc.)
1. Pourquoi Debezium a-t-il besoin de `wal_level=logical` ?
2. Que contiennent les champs `before`, `after` et `op` d'un message Debezium ? Que vaut `op` pour un UPDATE ?
3. Pourquoi le mot de passe n'apparaît-il pas dans `postgres-connector.json` ? Par quel mécanisme est-il injecté ?
4. Sans `REPLICA IDENTITY FULL`, que verrait-on dans `before` pour un UPDATE ?
5. Si Kafka Connect s'arrête une heure puis redémarre, perd-on les modifications faites entre-temps ? Pourquoi ?

<details><summary>Réponses</summary>

1. Pour que le WAL contienne assez d'informations pour décoder chaque ligne modifiée (décodage logique via `pgoutput`).
2. État avant, état après, type d'opération (`c`, `u`, `d`, `r`) ; `u` pour un UPDATE.
3. Il est remplacé par `${env:POSTGRES_PASSWORD}`, résolu par l'`EnvVarConfigProvider` du worker Connect à partir de la variable d'environnement venue de `.env`.
4. `null` (ou seulement la clé primaire) : PostgreSQL n'écrit pas l'ancienne ligne dans le WAL.
5. Non : l'offset (LSN) est stocké dans `_connect_offsets` et le slot de réplication retient le WAL non lu.
</details>

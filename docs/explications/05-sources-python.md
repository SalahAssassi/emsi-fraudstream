# 05 — Sources de données Python (seed, simulateur CDC, référentiel commerçants, générateur)

## 1. En une phrase
Quatre scripts Python (dans `src/sources/`, exécutés sous Windows) **alimentent la plateforme** : ils remplissent la base bancaire, y simulent l'activité du back-office, publient le référentiel commerçants et envoient les transactions dans Kafka.

## 2. Pourquoi ce choix
- **Rejouer le dataset dans Kafka plutôt que le lire directement dans Spark** : en architecture Kappa, *toutes* les données passent par le journal. Le CSV n'est qu'une source qui « émet » ses transactions ; on peut ainsi retraiter tout l'historique en relisant Kafka.
- **`confluent-kafka`** (basé sur librdkafka, en C) plutôt que `kafka-python` : bien plus rapide (~30 000 msg/s mesurés) et maintenu.
- **Messages en texte brut (toutes les valeurs en chaîne)** : Bronze doit garder la donnée *telle que reçue* ; le typage se fait en Silver. Cela évite aussi les pièges `cc_num`/`zip` convertis en nombres.
- **Référentiel commerçants dans un topic compacté** plutôt qu'une table : il reste dans le flux Kafka (Kappa), et la compaction garde la dernière version par commerçant, comme une table.

## 3. Comment ça marche

| Script | Rôle | Sortie |
|---|---|---|
| `common.py` | Connexions (secrets lus dans `.env` par python-dotenv), producteur Kafka fiable | — |
| `seed_bank.py` | 999 clients + 999 cartes réels du dataset → PostgreSQL | événements `op:"c"` dans `cdc.public.*` |
| `cdc_simulator.py` | UPDATE aléatoires : plafond (55 %), blocage (20 %), déblocage (15 %), déménagement (10 %) | événements `op:"u"` |
| `publish_merchants.py` | 693 commerçants (catégorie la plus fréquente, nom sans `fraud_`) | topic `ref.merchants` |
| `transaction_generator.py` | `replay` des CSV, `synthetic`, ou `both` | topic `transactions`, clé `cc_num` |
| `profile_dataset.py` | Profil du dataset (preuve 04) | console |

Points clés du code :
```python
# common.py — producteur fiable
"acks": "all", "enable.idempotence": True   # pas de perte, pas de doublon en cas de retry
"compression.type": "lz4", "linger.ms": 50  # envoi par lots compressés -> débit

# transaction_generator.py
pd.read_csv(..., dtype=str, keep_default_na=False, names=CSV_COLUMNS, chunksize=50_000)
#  dtype=str : cc_num / zip restent du texte ; le parseur gère "fraud_Rippin, Kub and Mann"
#  names=... : la 1re colonne sans nom devient "row_idx" (supprimée en Silver)
safe_produce(producer, "transactions", key=rec["cc_num"], ...)  # même carte -> même partition
producer.flush(60)   # dans un finally : sinon les messages en mémoire tampon sont perdus
```
Mode synthétique : cartes lues **dans PostgreSQL** (donc cohérentes avec le CDC), commerçants par catégorie et montants log-normaux estimés sur `fraudTest`, fraude injectée avec une probabilité `--fraud-rate` (0,5 % par défaut, proche des 0,52 % du dataset) selon un schéma typique (achat en ligne, 200-1200 $, souvent la nuit). `trans_date_trans_time` = maintenant.

Topics créés par `scripts/create_topics.sh` :
- `transactions` : 3 partitions, **rétention infinie** (`retention.ms=-1`) — le journal est la source de vérité rejouable ;
- `ref.merchants` : 1 partition, `cleanup.policy=compact` ;
- `fraud.alerts` : 3 partitions.

## 4. Ce que nous avons testé
- Profil du dataset : 1 852 394 lignes, 9 651 fraudes (0,521 %), 999 cartes = 999 personnes, 693 commerçants, `cc_num` de 11 à 19 chiffres → `docs/preuves/04_profil_dataset_et_seed.txt`.
- Seed : 999 clients, 999 cartes en base → preuve 04 ; snapshot Debezium : 999 + 999 événements.
- Rejeu complet : **1 852 394 messages en 59,3 s (~31 000 msg/s), 0 non livré** → `05_rejeu_complet.txt`.
- **Critère du 7 décembre (flux continu)** → `06_flux_continu_offsets.txt` : en ~65 s, `transactions` +1 200 (20 tx/s), `cdc.public.cartes` +58 et `cdc.public.clients` +2 (= 60 UPDATE). Le dernier événement CDC (carte 270, plafond 5000.00 → 15000.00) correspond à la dernière action du simulateur.

## 5. Explication orale (30-60 s)
« Nous avons trois sources, comme demandé. D'abord les transactions : un générateur Python rejoue les 1,85 million de transactions du dataset dans Kafka, dans l'ordre chronologique, à environ 30 000 messages par seconde, puis peut continuer avec des transactions synthétiques au même format. La clé du message est le numéro de carte, pour que toutes les transactions d'une carte restent ordonnées. Ensuite la base bancaire : un script charge les 999 clients et cartes réels dans PostgreSQL, et un simulateur modifie plafonds et statuts ; Debezium capte ces changements. Enfin le référentiel des 693 commerçants, publié dans un topic compacté. »

## 6. Questions possibles
1. **Pourquoi `cc_num` comme clé Kafka ?** — L'ordre n'est garanti que dans une partition ; la clé envoie toutes les transactions d'une carte dans la même partition, indispensable pour les features séquentielles (temps depuis la transaction précédente).
2. **Que garantit `enable.idempotence` ?** — Si le producteur renvoie un lot après un timeout, le broker détecte le doublon (numéro de séquence) et ne l'écrit pas deux fois.
3. **Pourquoi `flush()` ?** — `produce()` est asynchrone : le message est d'abord dans un tampon mémoire. Sans `flush()`, quitter le programme perd les derniers messages.
4. **Pourquoi tout envoyer en texte ?** — Bronze conserve la donnée brute ; le typage (et le rejet des valeurs invalides) est le rôle de Silver, avec Great Expectations.
5. **Les transactions synthétiques biaisent-elles le modèle ?** — Le modèle est entraîné uniquement sur `fraudTrain` et évalué sur `fraudTest` (champ `source_file`) ; les synthétiques servent à la démo temps réel.

## 7. Pièges rencontrés
- **Watermark et ordre d'arrivée** : nos premiers tests avaient mis des transactions synthétiques (datées de 2026) *avant* le rejeu de 2019. En streaming avec watermark sur l'heure de l'événement, toutes les données 2019 auraient été jugées « en retard » et ignorées. Solution : topic recréé et rejeu chronologique *avant* tout synthétique. À retenir pour Silver.
- **Kafka sans volume** : les journaux étaient dans `/tmp/kafka-logs`, dans la couche éphémère du conteneur → perdus à chaque `docker compose down`, ce qui casse la promesse de rejeu Kappa. Ajout du volume `kafka_data` + `KAFKA_LOG_DIRS`, persistance prouvée (`09_persistance_kafka_volume.txt`).
- Les topics créés automatiquement par Debezium ont 3 partitions (réglage par défaut du broker) : lire « le dernier message » demande de préciser la partition.
- Accents illisibles dans la console Windows → `PYTHONIOENCODING=utf-8`.
- Avertissement `Coordinator load in progress` au premier envoi idempotent juste après le démarrage de Kafka : transitoire, réessayé automatiquement.

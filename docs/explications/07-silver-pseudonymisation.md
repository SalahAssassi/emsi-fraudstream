# 07 — Couche Silver : typage, déduplication, pseudonymisation, référentiels CDC

## 1. En une phrase
Silver transforme le brut de Bronze en données **fiables et conformes au RGPD** : typées, sans doublon, sans données personnelles directes, validées par Great Expectations, et avec l'état courant des cartes, clients et commerçants.

## 2. Pourquoi ce choix
- **Pseudonymisation dès Silver** (et non en Gold) : toutes les couches en aval (Gold, ML, dashboards) n'ont jamais accès aux noms, adresses ou numéros de carte. Principe RGPD de *minimisation* et de *privacy by design*. Seul Bronze (accès restreint) contient le brut, nécessaire au rejeu.
- **SHA-256 salé** du numéro de carte plutôt qu'un simple SHA-256 : il n'existe que ~10¹⁶ numéros de carte possibles, un hash non salé se casse par force brute. Le sel (secret, `PSEUDO_SALT`) l'empêche. Le hash reste **stable** → on peut calculer des features par carte et faire des jointures.
- **Déduplication en deux niveaux** (voir `DECISIONS.md` D18) : `dropDuplicatesWithinWatermark(trans_num)` avec un watermark de 10 min sur `kafka_timestamp` (doublons rapprochés, état borné), puis `MERGE` Delta sur `trans_num` (garantie absolue, idempotence en cas de rejeu d'un micro-batch).

## 3. Comment ça marche
Fichier : `src/fraudspark/silver.py` (fonction `foreachBatch` = code Python exécuté à chaque micro-batch).

Chemin d'une transaction :
1. `from_json(value)` avec un schéma 100 % texte → colonnes.
2. Typage avec `try_cast` / `try_to_timestamp` : une valeur invalide devient `NULL` (au lieu de planter le job, mode ANSI de Spark 4) et la ligne part en quarantaine.
3. Suppression de `row_idx` (index du CSV) et de `unix_time` (décalé de 7 ans) ; la date de référence est `trans_date_trans_time`.
4. Watermark 10 min + dédup sur `dedup_key` (= `trans_num`, ou la position Kafka si `trans_num` est absent).
5. `foreachBatch` : Great Expectations (rapport) → quarantaine → pseudonymisation → `MERGE`.

Pseudonymisation (`pseudonymize_transactions`) :
| Donnée brute | Silver |
|---|---|
| `cc_num` | `card_hash` = SHA-256(sel + cc_num) et `cc_masked` = 6 premiers + `*` + 4 derniers (PCI-DSS) |
| `first`, `last`, `street`, `job` | **supprimés** |
| `dob` | `age_band` (tranche d'âge **au moment de la transaction**) |
| `lat`, `long` du client | arrondis à 2 décimales (~1 km) |
| `zip` | `zip3` (3 premiers chiffres) |

Référentiels (CDC) : pour chaque micro-batch, on garde le **dernier événement par clé** (même clé → même partition → l'offset donne l'ordre), puis `MERGE` : `op = 'd'` → `DELETE`, sinon `UPSERT`. Les *tombstones* Debezium (valeur nulle) sont ignorés. Les clients sont pseudonymisés de la même façon.

## 4. Ce que nous avons testé
Preuve `docs/preuves/11_bronze_silver_ge.txt` :
- `silver.transactions` = **1 853 614** = 1 852 394 (dataset) + 1 200 (synthétiques) + 20 (doublons injectés, gardés une fois) ; **0 doublon** (`count = countDistinct(trans_num)`).
- Les 20 transactions envoyées deux fois et les 50 lignes de `fraudTest` renvoyées une 2e fois n'apparaissent qu'une fois.
- Schéma Silver : **aucune** des colonnes `first, last, street, dob, cc_num, job, zip, lat, long`. Exemple : `cc_masked = 481083*********4272`, `age_band = 26-35`.
- Fraudes : 7 506 (train) + 2 145 (test) = 9 651, identique au profil du dataset (preuve 04).
- CDC : 999 cartes (22 bloquées), carte 270 à `plafond = 15000.00` (dernier UPDATE du simulateur), 999 clients, 693 commerçants.
- **Reprise après panne** : le 1er lancement a échoué au batch 3 (cast `'douze'`) ; après correction, la relance a repris **au batch 3** sans retraiter ni dupliquer les batchs 0-2.

## 5. Explication orale (30-60 s)
« Silver, c'est la donnée propre et conforme. On type chaque champ ; une valeur invalide ne fait pas planter le flux, elle envoie la ligne en quarantaine. On supprime les doublons sur l'identifiant de transaction, avec un watermark de dix minutes pour le flux et un MERGE Delta comme filet de sécurité. Surtout, on pseudonymise : le numéro de carte devient un hash SHA-256 salé, plus un numéro masqué six plus quatre ; les noms et adresses disparaissent ; la date de naissance devient une tranche d'âge. Ainsi, Gold, le machine learning et les tableaux de bord ne voient jamais de données personnelles directes. »

## 6. Questions possibles
1. **Pseudonymisation ou anonymisation ?** — Pseudonymisation : avec le sel et les données Bronze on peut ré-identifier, donc les données restent personnelles au sens du RGPD (mais le risque est fortement réduit). L'anonymisation serait irréversible et empêcherait les features par carte.
2. **Pourquoi saler le hash ?** — L'espace des numéros de carte est petit : sans sel, on retrouve un numéro en calculant tous les hash possibles.
3. **Pourquoi le watermark sur l'heure d'arrivée et pas sur l'heure de l'événement ?** — Lors du rejeu historique, les 3 partitions avancent en parallèle et peuvent se décaler de plusieurs heures de temps « métier » ; un watermark de 10 min sur l'heure de l'événement jetterait silencieusement des transactions valides. En temps réel, les deux horloges coïncident.
4. **Que se passe-t-il si un micro-batch est rejoué après une panne ?** — Le MERGE n'insère que les `trans_num` absents et les écritures de quarantaine/qualité utilisent `txnAppId/txnVersion` : rien n'est dupliqué.
5. **Comment gérez-vous les suppressions venant de PostgreSQL ?** — Événement Debezium `op='d'` → `whenMatchedDelete` dans le MERGE : la ligne disparaît de `silver.cartes`/`silver.clients`.

## 7. Pièges rencontrés
- **Mode ANSI de Spark 4** : `cast('douze' as double)` lève une erreur au lieu de renvoyer NULL → `try_cast`, `try_to_timestamp`.
- Colonnes Spark créées à l'import du module (avant la session) → `AssertionError` ; les règles sont des expressions SQL en texte, évaluées au moment de l'exécution.
- Dédup sur `trans_num` NULL : toutes les lignes sans identifiant auraient été vues comme un seul doublon → clé de secours = position Kafka.
- État de dédup volumineux (1,85 M clés) → state store **RocksDB** (sur disque) au lieu du tas Java.
- Beaucoup de petits fichiers (partitionnement par jour × micro-batch : 2 786 objets) → `OPTIMIZE` prévu dans le DAG Airflow quotidien.

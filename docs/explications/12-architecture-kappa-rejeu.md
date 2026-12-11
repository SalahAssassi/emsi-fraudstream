# 12 — Architecture Kappa et rejeu démontrable

## 1. En une phrase
Dans FraudStream, **toutes les données passent par le journal Kafka** et sont traitées par **un seul code** Spark Structured Streaming ; pour corriger ou faire évoluer la logique, on **rejoue le journal depuis le début** dans de nouvelles tables (`_v2`), au lieu de maintenir une seconde chaîne batch.

## 2. Pourquoi ce choix (Kappa vs Lambda)
| | Lambda | Kappa (notre choix) |
|---|---|---|
| Chaînes de traitement | 2 : batch (exact, lent) + vitesse (approché, rapide) | 1 : streaming |
| Code à maintenir | 2 versions de la même logique, qui divergent | 1 seule |
| Retraitement | relancer le batch sur l'historique | rejouer le journal Kafka depuis `earliest` |
| Prérequis | stockage de l'historique (HDFS…) | journal conservé assez longtemps |

Nous avons choisi Kappa parce que la détection de fraude est un besoin **temps réel**, que Spark Structured Streaming traite le streaming et le rejeu avec la même API (`trigger(availableNow)` pour rattraper, `processingTime` pour le temps réel), et parce qu'une seule logique évite les écarts entre deux chaînes.

**Limites de Kappa (à assumer à l'oral) :**
- il faut **conserver le journal** : rétention infinie du topic `transactions` (D11), d'où un coût disque qui grandit avec le temps (en production : *tiered storage* de Kafka, ou Bronze Delta comme journal de long terme) ;
- un rejeu complet est **long et coûteux** quand l'historique est énorme (ici ~6 min pour 1,85 M messages) ;
- les traitements très « batch » (entraînement ML sur tout l'historique, cube OLAP) restent plus naturels en batch : chez nous ils lisent les tables Delta produites par le flux (Gold), ce qui reste compatible avec Kappa car **la vérité vient du journal**.

## 3. Comment ça marche
- Kafka : topic `transactions` en rétention infinie, volume persistant (`kafka_data`).
- Chaque table et chaque checkpoint a un chemin suffixé par `FS_TABLE_SUFFIX` (`src/fraudspark/common.py`) :
  ```python
  SUFFIX = os.getenv("FS_TABLE_SUFFIX", "")
  def path(layer, table):  return f"{LAKE}/{layer}/{table}{SUFFIX}"
  def checkpoint(name):    return f"{LAKE}/checkpoints/{name}{SUFFIX}"
  ```
  Un **nouveau checkpoint** = Spark ne connaît aucun offset déjà lu → il repart de `startingOffsets=earliest`.
- DAG `replay_kappa` (`airflow/dags/replay_kappa.py`) : arrêt des flux → `kappa_replay.py reset` (vide les chemins `_v2`, refuse de toucher la v1) → Bronze `_v2` depuis `earliest` → Silver `_v2` avec la **nouvelle règle** (`QUALITY_AMT_MAX=5000`) → Gold `_v2` → `kappa_replay.py compare`.
- Bascule : une fois la v2 validée, on pointerait les consommateurs (Superset, scoring) vers `_v2` ; la v1 reste disponible pour revenir en arrière.

## 4. Ce que nous avons testé
**Rejeu réel par le DAG `replay_kappa`** (preuve 21, 11/12, paramètres `_v2` et montant maximal 5 000 $), 10,3 min au total, la v1 restant en service :
| Table | v1 | v2 | Écart |
|---|---|---|---|
| bronze.transactions | 1 854 375 | 1 854 375 | 0 |
| bronze.cdc / merchants | 2 058 / 693 | 2 058 / 693 | 0 |
| silver.transactions | 1 854 214 | 1 854 019 | −195 |
| silver.transactions_rejected | 91 | 286 | +195 |
| silver.cartes / clients | 999 / 999 | 999 / 999 | 0 |
| gold.fact_transactions | 1 854 214 | 1 854 019 | −195 |

Enseignements :
- le journal Kafka relu depuis le début redonne **exactement** le même Bronze et les mêmes référentiels CDC : la reconstruction est fiable ;
- la nouvelle règle isole 195 transactions de plus de 5 000 $ (`montant_hors_bornes` : 21 → 216) ;
- le nombre de fraudes est **identique** (9 675) : aucune transaction de plus de 5 000 $ n'est une fraude, la règle ne ferait donc perdre aucun exemple de fraude au modèle. C'est exactement le type d'analyse d'impact que permet la comparaison v1/v2 **avant** de basculer.

## 5. Explication orale (30-60 s)
« Nous avons choisi une architecture Kappa : un seul pipeline de streaming, et Kafka comme source de vérité. Le jour où la règle métier change — par exemple, on décide qu'un montant de plus de 5 000 dollars doit être mis en quarantaine — on ne réécrit pas un traitement batch séparé : on relance le même code avec un nouveau checkpoint, il relit tout le journal depuis le premier message et écrit des tables v2. On compare ensuite v1 et v2 avant de basculer. C'est ce que fait notre DAG replay_kappa, et nous l'avons exécuté pour de vrai. »

## 6. Questions possibles
1. **Qu'est-ce qu'un rejeu dans Kafka ?** — Relire un topic à partir d'un offset ancien (ici le premier) ; possible car Kafka conserve les messages après lecture.
2. **Pourquoi un nouveau checkpoint ?** — Le checkpoint mémorise les offsets déjà traités ; en le gardant, Spark ne relirait que les nouveaux messages.
3. **Que deviennent les consommateurs pendant le rejeu ?** — Ils continuent de lire la v1 : le rejeu écrit dans des tables séparées.
4. **Le CDC est-il aussi rejoué ?** — Oui : les topics `cdc.public.*` sont relus depuis le début ; comme ils contiennent le snapshot initial (`op=r`) puis tous les changements, l'état final des référentiels est reconstruit à l'identique.
5. **Quelle est la principale limite ?** — Le coût de stockage du journal et la durée du rejeu quand l'historique devient très grand.

## 7. Pièges rencontrés
- Sans volume Kafka, le journal disparaissait à chaque `down` : le rejeu aurait été impossible (D12).
- Watermark sur l'heure d'événement incompatible avec un rejeu historique parallèle → watermark sur l'heure d'arrivée + MERGE (D18).
- Les topics CDC, créés automatiquement par Debezium, avaient la rétention par défaut de 7 jours : créés le 06/12, ils auraient pu être purgés le jour de la soutenance (13/12) et le rejeu n’aurait plus reconstruit les référentiels. Corrigé : `retention.ms=-1` (`scripts/create_topics.sh`, D33). En production, on les compacterait (`cleanup.policy=compact`).

# 08 — Great Expectations et quarantaine

## 1. En une phrase
Great Expectations (GE) vérifie chaque micro-batch **à l'entrée de Silver** contre une suite de 13 règles ; les lignes qui violent une règle sont isolées dans `silver.transactions_rejected` (quarantaine) au lieu de polluer Silver/Gold, et le résultat de chaque contrôle est historisé dans `silver.quality_results`.

## 2. Pourquoi ce choix
- **GE** est le standard open source de la qualité des données : règles déclaratives lisibles (« la colonne amt doit être entre 0,01 et 50 000 »), rapports détaillés (nombre et % de valeurs fautives, exemples). Alternatives : Deequ (Scala, moins lisible), Soda (SaaS en partie), règles SQL maison (pas de rapport standard).
- **Quarantaine plutôt que suppression** : on ne perd rien, on peut analyser et corriger, et on mesure la qualité dans le temps (indicateur Grafana « lignes en quarantaine »).
- **Une seule définition des règles** (`RULES` dans `quality.py`) sert à la fois à GE (rapport) et au routage Spark (quarantaine) : impossible que les deux divergent.

## 3. Comment ça marche
Fichier `src/fraudspark/quality.py` :
```python
RULES = [  # (code de rejet, expectation GE, condition SQL "valide")
  ("montant_hors_bornes",
   gxe.ExpectColumnValuesToBeBetween(column="amt", min_value=0.01, max_value=50000),
   "amt BETWEEN 0.01 AND 50000"),
  ("categorie_inconnue",
   gxe.ExpectColumnValuesToBeInSet(column="category", value_set=CATEGORIES),
   "category IN ('entertainment', ...)"),
  ...  # 13 règles : trans_num (présent, 32 hexa), cc_num (11-19 chiffres), date, montant,
       # catégorie, lat/long client et commerçant, label 0/1, genre M/F
]
```
- `add_rejection_reasons(df)` ajoute un tableau `rejection_reasons` (codes violés ; `NULL` = violation).
- `GEValidator` : contexte GE **éphémère** créé une fois, source de données Spark, suite `silver_transactions` ; `validate(df, batch_id)` renvoie le succès global et une ligne par expectation.
- Dans `silver.py` (`foreachBatch`) : GE → écriture `silver/quality_results` → lignes avec motif → `silver/transactions_rejected` (sans données personnelles en clair : PAN masqué, lien vers Bronze par `kafka_offset`) → lignes valides → Silver.
- Les écritures utilisent `txnAppId` + `txnVersion = batch_id` : si le batch est rejoué, Delta ignore l'écriture déjà faite (idempotence).

Pour tester, le générateur a un mode `--mode anomalies` qui envoie 9 types de corruption (10 de chaque), 1 JSON illisible et 20 doublons.

## 4. Ce que nous avons testé
Preuves `10_injection_anomalies.txt` et `11_bronze_silver_ge.txt` :
- 91 messages défectueux injectés → **91 lignes en quarantaine** ; 11 lignes par motif (10 + le JSON illisible, qui viole presque toutes les règles), 21 `montant_hors_bornes` (10 négatifs + 10 « douze » non numériques + le JSON).
- Batchs 0-2 (1,6 M lignes du dataset) : 13/13 expectations réussies. Batch 3 : 9 en échec ; batch 4 : 8 en échec, avec le nombre exact de valeurs fautives par colonne.
- Aucune ligne valide perdue : 1 853 614 en Silver = attendu.

## 5. Explication orale (30-60 s)
« À l'entrée de Silver, chaque micro-batch passe par Great Expectations : treize règles, par exemple un montant entre un centime et cinquante mille dollars, une catégorie connue, un numéro de carte de 11 à 19 chiffres. Les résultats sont historisés dans une table de qualité. Les lignes fautives ne sont pas supprimées : elles vont en quarantaine avec la liste des règles violées. Pour le prouver, nous avons injecté 91 messages corrompus : les 91 se retrouvent en quarantaine, avec le bon motif, et aucune transaction valide n'est perdue. »

## 6. Questions possibles
1. **Pourquoi ne pas simplement filtrer les mauvaises lignes ?** — On perdrait l'information ; la quarantaine permet l'analyse, la correction et le suivi de la qualité.
2. **GE ralentit-il le flux ?** — Chaque expectation est un job Spark ; sur 530 000 lignes c'est quelques secondes. Le batch reste bien sous l'intervalle de déclenchement en temps réel (petits batchs).
3. **Pourquoi le JSON illisible viole-t-il plusieurs règles ?** — `from_json` renvoie tous les champs à NULL ; chaque règle portant sur une colonne obligatoire échoue.
4. **Les règles sont-elles versionnées ?** — Oui, dans le code (Git) ; le nom de la suite est stocké avec chaque résultat.
5. **Que contient la quarantaine en termes de données personnelles ?** — Rien de direct : PAN masqué, pas de nom ; le message complet reste en Bronze (accès restreint), retrouvable par l'offset Kafka.

## 7. Pièges rencontrés
- GE 1.5/1.6 refuse Python 3.13 → GE **1.11.3**.
- GE ignore les NULL dans les règles « between/in_set/regex » (c'est voulu) → règles `not_null` dédiées (`trans_num`, `trans_ts`, `amt`).
- Le JSON illisible est compté dans plusieurs motifs : c'est normal, une ligne peut violer plusieurs règles (le total des motifs dépasse donc 91).

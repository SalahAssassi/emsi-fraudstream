# 10 — Machine learning : features, 3 modèles, MLflow, scoring

## 1. En une phrase
À partir des transactions Silver, nous calculons des features **par carte et sans fuite d'information**, entraînons et comparons trois modèles Spark MLlib (régression logistique, Random Forest, GBT), suivons tout dans **MLflow**, promouvons le meilleur sous l'alias `production`, puis un job de scoring produit les alertes (`gold.fraud_alerts` + topic `fraud.alerts`).

## 2. Pourquoi ce choix
- **Spark MLlib** (exigé) : entraînement distribué sur les tables Delta, sans sortir les données ; même moteur que le pipeline.
- **3 familles de modèles** : la régression logistique (référence linéaire, interprétable), le Random Forest (non linéaire, robuste) et le GBT (*boosting*, souvent le meilleur sur données tabulaires).
- **Découpage temporel** (D28) : apprentissage sur le passé, test sur le futur (fraudTest = juin-déc. 2020). Un découpage aléatoire mélangerait passé et futur d'une même carte et surestimerait les performances.
- **AUC-PR comme métrique principale** : avec 0,39 % de fraudes dans le test, un modèle qui dit toujours « normal » a 99,6 % d'exactitude ; l'AUC-ROC reste élevée même pour un modèle médiocre car elle intègre l'énorme masse des vrais négatifs. L'AUC-PR mesure directement le compromis précision/rappel **sur la classe fraude**. Référence : un modèle aléatoire a une AUC-PR ≈ 0,0039 (le taux de fraude).
- **`weightCol`** (D29) plutôt que sous-échantillonnage : on garde toutes les données ; chaque fraude pèse ~173 fois plus qu'une transaction normale (86,9 / 0,503).
- **MLflow** : traçabilité (paramètres, métriques, artefacts, modèle) et **registre** avec alias `production` : le scoring charge toujours « le modèle en production » sans connaître sa version.

## 3. Comment ça marche
Fichiers : `src/fraudspark/features.py`, `train.py`, `promote.py`, `score.py`, `verify_features.py`, notebook `notebooks/ml_resultats.ipynb`.

**Features** (une seule fonction `compute_features`, utilisée à l'entraînement ET au scoring) :
| Feature | Calcul (fenêtre par carte, ordonnée par le temps) |
|---|---|
| `amt`, `log_amt` | montant, log(1 + montant) |
| `ratio_moyenne_carte` | montant / moyenne des montants **précédents** de la carte (1 si aucun) |
| `nb_tx_1h`, `nb_tx_24h`, `montant_24h` | transactions de la carte dans la dernière heure / 24 h |
| `secondes_depuis_prec` | temps depuis la transaction précédente de la carte |
| `distance_km` | distance Haversine client ↔ commerçant |
| `heure`, `jour_semaine`, `est_nuit` | contexte temporel |
| `category`, `age_band`, `gender` | catégorielles (StringIndexer + OneHotEncoder) |
| `log_city_pop` | log de la population de la ville |

**Sans fuite** : les fenêtres ne regardent que le passé (`rowsBetween(unboundedPreceding, -1)` pour la moyenne, `rangeBetween(-86400, 0)` pour les 24 h) ; le label `is_fraud` n'entre jamais dans une feature.

**Entraînement** (`train.py`) : pipeline `StringIndexer → OneHotEncoder → VectorAssembler (→ StandardScaler pour la LR) → classifieur(weightCol="poids")`. Pour chaque modèle : AUC-PR et AUC-ROC (validation et test), tableau précision/rappel/F1 pour 95 seuils sur la validation, **seuil = celui qui maximise le F1 en validation**, puis matrice de confusion sur le test avec ce seuil. Tout est journalisé dans MLflow (run par modèle, tag `session`).

**Promotion** (`promote.py`) : meilleur modèle = meilleure AUC-PR de **validation** ; il devient `production` seulement si son AUC-PR test dépasse celle de la version en production. Le seuil est stocké en tag de la version.

**Scoring** (`score.py`) : charge `models:/fraudstream-detecteur-fraude@production` ; alerte si `score ≥ seuil` **ou** carte bloquée **ou** montant > plafond (états venus du CDC). Mode `batch` (sur fraudTest) et mode `stream` (micro-batchs de Silver, features calculées avec l'historique récent + un résumé du passé ancien, mathématiquement identique — vérifié par `verify_features.py`).

## 4. Ce que nous avons testé
**Découpage** (preuve 15) : coupure au 06/03/2020 06:26:20 ; apprentissage 1 037 288 transactions (5 968 fraudes), validation 259 387 (1 538), test fraudTest 555 719 (2 145 fraudes, 0,39 %).

**Comparaison des 3 modèles** (preuve 15, test = fraudTest, seuil choisi sur la validation) :
| Modèle | AUC-PR val. | AUC-PR test | AUC-ROC test | Seuil | Précision | Rappel | F1 | TP | FP | FN | Entraînement |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Régression logistique | 0,4172 | 0,3076 | 0,9863 | 0,96 | 0,361 | 0,709 | 0,478 | 1 520 | 2 692 | 625 | 11 s |
| **Random Forest** | **0,9126** | 0,8736 | 0,9962 | 0,87 | 0,808 | 0,804 | 0,806 | 1 725 | 410 | 420 | 47 s |
| GBT | 0,9085 | 0,8808 | 0,9974 | 0,96 | 0,790 | 0,848 | 0,818 | 1 818 | 483 | 327 | 71 s |

Lecture :
- L'AUC-ROC de la régression logistique (0,986) paraît excellente alors que son AUC-PR n'est que de 0,31 : elle génère 2 692 fausses alertes pour 1 520 fraudes détectées. C'est exactement pourquoi l'AUC-PR est notre métrique principale.
- Les arbres captent les interactions non linéaires (montant × heure × catégorie) : AUC-PR ≈ 0,87-0,88, soit ~225 fois mieux qu'un modèle aléatoire (0,0039).
- **Promotion** : le RF a la meilleure AUC-PR de **validation** (0,9126 contre 0,9085) → promu `production` (version 2, remplace la LR version 1). Sur le test, le GBT est très légèrement meilleur (0,8808 contre 0,8736) : nous ne changeons **pas** la décision après avoir vu le test, sinon le test deviendrait une seconde validation et sa mesure serait biaisée. L'écart est de 0,007, dans le bruit d'un échantillon de 2 145 fraudes.

**Pas d'écart entraînement / temps réel** (preuve 16, `verify_features.py`) : sur 300 transactions de 254 cartes, les 12 features numériques calculées par la méthode « flux » (historique récent + résumé du passé) sont **identiques** à celles de la méthode « historique complet » : 0 différence.

**Scoring batch** (preuve 17) : fraudTest scoré en 36 s → 14 558 alertes, dont 2 135 « score_ml » (= TP 1 725 + FP 410 du RF), 366 dépassements de plafond, 12 194 cartes bloquées ; 14 558 messages dans `fraud.alerts` (4 653 + 5 022 + 4 883). Limite assumée : en rejeu historique, le statut « bloquée » est l'état actuel de la carte appliqué à tout son historique.

**Scoring en flux** (preuve 18) : 600 transactions synthétiques → Bronze → Silver → `score.py --mode stream` à partir de la version Delta 5 : 1 micro-batch de 600 transactions traité en 39 s, 23 alertes (6 fraudes connues, dont 5 par le modèle), présentes à la fois dans Delta et dans Kafka (offsets 14 558 → 14 581).

**Notebook** `notebooks/ml_resultats.ipynb` exécuté (`jupyter nbconvert --execute`) : tableau comparatif, courbes précision/rappel en fonction du seuil, matrice de confusion du modèle en production, importance des features, répartition des alertes.

## 5. Explication orale (30-60 s)
« Pour le machine learning, nous calculons pour chaque transaction des indicateurs sur le passé de la carte : est-ce un montant inhabituel par rapport à sa moyenne, combien de transactions dans la dernière heure, à quelle distance du domicile. Nous comparons trois modèles avec un découpage temporel : on apprend sur 2019, on teste sur fin 2020. Comme il n'y a que 0,4 % de fraudes, nous jugeons sur l'AUC-PR et pas sur l'exactitude : la régression logistique a une AUC-ROC de 0,99 mais une AUC-PR de 0,31, alors que le Random Forest atteint 0,87, avec 81 % de précision et 80 % de rappel. MLflow garde la trace de chaque essai ; le meilleur est promu automatiquement sous l'alias production, et le job de scoring le charge pour produire les alertes dans Delta et dans Kafka. »

## 6. Questions possibles
1. **Pourquoi l'AUC-PR plutôt que l'exactitude ou l'AUC-ROC ?** — Classes très déséquilibrées : l'exactitude est trompeuse (99,6 % en disant toujours « normal ») et l'AUC-ROC reste flatteuse ; l'AUC-PR se concentre sur la classe fraude.
2. **Comment évitez-vous la fuite d'information ?** — Découpage temporel, features calculées uniquement sur le passé de la carte, seuil et choix du modèle faits sur la validation, test jamais utilisé pour décider.
3. **Pourquoi pondérer plutôt que sous-échantillonner ?** — On garde toute l'information des transactions normales ; la pondération rééquilibre la fonction de perte.
4. **Comment le seuil est-il choisi ?** — Sur la validation, celui qui maximise le F1 ; en entreprise on le choisirait selon le coût d'une fraude ratée vs le coût d'une alerte inutile.
5. **Comment le modèle passe-t-il en production ?** — Registre MLflow : la nouvelle version reçoit l'alias `production` seulement si elle bat l'actuelle ; le scoring charge toujours l'alias, sans redéploiement.

## 7. Pièges rencontrés
- MLflow 3.1 : `mlflow.spark.log_model(name=...)` non supporté → `artifact_path`. Le message `No FileSystem for scheme "mlflow-artifacts"` est normal : MLflow tente d'abord d'écrire le modèle via Spark, puis l'enregistre en local et l'envoie au serveur.
- Mode ANSI de Spark 4 : division par zéro = erreur → `try_divide` dans les features.
- Serveur MLflow à un seul worker synchrone : figé pendant l'envoi des ~100 fichiers d'un modèle Spark (`WORKER TIMEOUT`) → gunicorn en threads (D34). L'envoi reste lent (~5 min par modèle, B02).
- `publish()` : l'anti-jointure « alertes nouvelles » était évaluée paresseusement **après** le MERGE → 0 alerte envoyée dans Kafka. Corrigé en la matérialisant avant (`localCheckpoint(eager=True)`).
- Le `PYTHONPATH` du Dockerfile écrasait celui de l'image : `spark-submit` fonctionnait, mais pas le kernel Jupyter (`No module named 'pyspark'`) → chemins pyspark/py4j ajoutés.
- Mémoire : entraînement avec `--driver-memory 3g` dans un conteneur limité à 4 Go ; ne jamais lancer un autre job Spark en parallèle.

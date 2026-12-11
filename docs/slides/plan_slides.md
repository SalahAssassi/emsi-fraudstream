# Plan des slides — Soutenance FraudStream (13/12/2026)

Durée cible : **15 min de présentation + 5 min de démo**, puis questions. Environ 16 slides, 1 idée par slide.
Règle : chaque chiffre affiché vient d'une preuve (`docs/preuves/`), indiquée en petit en bas de la slide.

| # | Titre | Contenu (visuel) | Message oral clé | Durée |
|---|---|---|---|---|
| 1 | FraudStream | Titre, équipe, EMSI 5IIR, date | « Détecter la fraude pendant qu'elle se produit » | 0:20 |
| 2 | Le problème | 0,52 % de fraudes ; 86 % la nuit ; coût de la fraude ; besoin temps réel | Rare, coûteuse, il faut réagir en secondes [P04, P13] | 0:50 |
| 3 | Objectifs et périmètre | Chaîne de bout en bout : sources → alertes → tableaux de bord, gouvernance | Une plateforme complète, reproductible sur un poste | 0:40 |
| 4 | Architecture Kappa | Schéma général (rapport § 3.1) | Un seul pipeline, Kafka source de vérité, rejeu possible | 1:20 |
| 5 | Données et sources | 1,85 M transactions, 999 cartes, PostgreSQL + CDC, générateur, pièges du dataset | Trois sources réalistes dont un CDC [P02, P05] | 1:00 |
| 6 | Ingestion : Kafka + Debezium | Topics (tableau), message Debezium before/after | Chaque UPDATE en base arrive dans Kafka [P02, P09] | 1:00 |
| 7 | Lakehouse Bronze / Silver / Gold | 3 couches + niveau de confidentialité C3/C2/C1 | Brut → fiable et pseudonymisé → décisionnel | 1:00 |
| 8 | Qualité des données | 13 règles GE, quarantaine, injection d'anomalies, porte qualité qui a arrêté la chaîne | La qualité est vérifiée, pas supposée [P10, P11, P19a] | 1:20 |
| 9 | Gold : étoile et CUBE | Schéma en étoile ; tableau nuit/jour ; shopping_net × nuit 4,24 % | Le cube révèle où et quand frauder [P13] | 1:00 |
| 10 | Features sans fuite | Fenêtres par carte ; ratio 7,07 vs 0,98 ; 0 différence entraînement/temps réel | Mêmes features à l'entraînement et en production [P14, P16] | 1:00 |
| 11 | 3 modèles, 1 métrique honnête | Tableau LR/RF/GBT ; AUC-ROC 0,99 vs AUC-PR 0,31 pour la LR | AUC-PR : la LR « semble » bonne mais ne l'est pas [P15] | 1:30 |
| 12 | MLflow et promotion | Capture MLflow (runs + registre, alias production) ; RF choisi sur la validation | Traçabilité et promotion automatique, sans tricher sur le test [P15] | 0:50 |
| 13 | Scoring et alertes | 3 motifs, Delta + Kafka ; 14 558 alertes batch, 23 en flux | Les alertes sont consommables en temps réel [P17, P18] | 0:50 |
| 14 | Orchestration et rejeu Kappa | Capture Airflow (graphe du DAG) ; tableau v1/v2 | Une nouvelle règle = rejouer le journal, comparer, basculer [P19, P21] | 1:00 |
| 15 | Restitution, supervision, gouvernance | Capture Superset + Grafana ; matrice des rôles (refus testés) ; RGPD | Les bonnes personnes voient les bonnes données [P20, P22-24] | 1:00 |
| 16 | Bilan, limites, perspectives | Ce qui marche / limites (mono-machine, Kafka et RGPD) / suite (K8s, ONNX, dérive) | Honnêtes sur les limites, clairs sur la suite | 0:40 |
| — | **Démo** | voir `docs/demo/scenario_demo.md` | | 5:00 |

## Captures à préparer (la veille, plateforme démarrée)
1. Kafka UI : topics et nombre de messages (slide 6).
2. MLflow : liste des runs de la session + page du modèle enregistré avec l'alias `production` (slide 12).
3. Airflow : vue *Graph* du DAG `fraudstream_daily` avec toutes les tâches vertes ; vue `replay_kappa` (slide 14).
4. Superset : tableau de bord « FraudStream — Fraude » (slide 15).
5. Grafana : tableau de bord « santé du pipeline » pendant un flux continu (slide 15).
6. Extrait de `governance/catalogue/catalogue.md` (graphe de lignage) (slide 15).

## Répartition orale (à adapter à l'équipe)
- Slides 1-4 : introduction et architecture.
- Slides 5-9 : données, ingestion, lakehouse, Gold.
- Slides 10-13 : machine learning et scoring.
- Slides 14-16 + démo : orchestration, restitution, gouvernance, bilan.

## Questions probables (préparées dans les fiches `docs/explications/`, section 6)
Kappa vs Lambda · exactly-once / idempotence · pourquoi AUC-PR · fuite d'information · pseudonymisation vs anonymisation · pourquoi pas OpenMetadata · lag Spark vs consumer lag · effacement dans Kafka · passage à l'échelle.

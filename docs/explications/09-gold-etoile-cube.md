# 09 — Couche Gold : schéma en étoile, GROUP BY CUBE, KPI

## 1. En une phrase
Gold transforme Silver en un **modèle décisionnel en étoile** (une table de faits, cinq dimensions) et en agrégats métier (cube OLAP, KPI quotidiens, taux de fraude par catégorie, État, heure × jour) prêts pour les tableaux de bord et l'analyse.

## 2. Pourquoi ce choix
- **Schéma en étoile (Kimball)** plutôt qu'une grande table plate : les analystes et Superset filtrent par axes (date, heure, carte, client, commerçant) avec des jointures simples ; chaque dimension décrit une seule chose, sans redondance massive dans la table de faits.
- **Flocon (snowflake) écarté** : plus normalisé mais plus de jointures, sans gain réel à notre volumétrie.
- **`GROUP BY CUBE`** : une seule requête calcule *toutes* les combinaisons de regroupement (2³ = 8 pour 3 axes), au lieu de 8 requêtes `GROUP BY` + `UNION`. C'est l'opération OLAP de base (roll-up / drill-down).
- **Recalcul complet (overwrite) à chaque exécution** : Gold est entièrement dérivé de Silver (principe Kappa : on peut tout recalculer) ; Delta rend l'écrasement atomique (les lecteurs voient l'ancienne ou la nouvelle version, jamais un état intermédiaire). Durée mesurée : 1 min 38 s.

## 3. Comment ça marche
Fichier `src/fraudspark/gold.py` (Spark SQL sur des vues temporaires).

| Table | Grain / contenu |
|---|---|
| `fact_transactions` | 1 ligne = 1 transaction : `date_key`, `heure`, `card_hash`, `client_id`, `merchant_id`, `categorie`, `montant`, `est_fraude` |
| `dim_date` | `date_key` (yyyyMMdd), année, trimestre, mois, jour, jour de semaine, week-end |
| `dim_time` | 24 heures, période (nuit / matin / après-midi / soir), `est_nuit` |
| `dim_card` | carte pseudonymisée : `cc_masked`, plafond, statut (venus du CDC) |
| `dim_client` | genre, tranche d'âge, ville, État, `zip3`, population |
| `dim_merchant` | nom nettoyé (sans `fraud_`), catégorie principale |
| `cube_fraude` | `GROUP BY CUBE(categorie, tranche_age, periode)` + `GROUPING_ID` |
| `kpi_daily` | par jour : nb transactions, nb fraudes, taux, montants, panier moyen, cartes actives, alertes |
| `agg_categorie`, `agg_etat`, `agg_heatmap` | agrégats pour les graphiques Superset |

Le cube :
```sql
SELECT f.categorie, cl.tranche_age, ti.periode,
       GROUPING_ID(f.categorie, cl.tranche_age, ti.periode) AS niveau_agregation,
       COUNT(*) AS nb_transactions, SUM(f.est_fraude) AS nb_fraudes,
       ROUND(100 * AVG(f.est_fraude), 3) AS taux_fraude_pct, ...
FROM fact_transactions f JOIN dim_client cl ... JOIN dim_time ti ...
GROUP BY CUBE(f.categorie, cl.tranche_age, ti.periode)
```
`GROUPING_ID` est un nombre binaire : un bit à 1 = colonne « agrégée » (affichée NULL, signifie « toutes »). Niveau 0 = détail complet ; 7 (= 111) = total général ; 6 (= 110) = par période seule.

## 4. Ce que nous avons testé
Preuve `docs/preuves/13_gold_cube.txt` :
- Intégrité de l'étoile : 1 853 614 faits, **0** clé orpheline vers chaque dimension.
- Total du cube (niveau 7) : 1 853 614 transactions, **9 662 fraudes** (= 9 651 du dataset + 11 synthétiques), taux 0,521 %.
- **La nuit** : 1,498 % de fraude contre ~0,10 % le reste de la journée (≈ 15×) ; 8 316 fraudes sur 9 662 ont lieu la nuit.
- Combinaison la plus risquée : `shopping_net` × nuit = **4,239 %**.
- Par catégorie : `shopping_net` 1,59 %, `misc_net` 1,31 %, `grocery_pos` 1,27 %.
- Par âge : les 56-65 ans (0,67 %) et 66+ (0,66 %) sont les plus touchés.
- `dim_date` : 731 jours ; le dataset couvre 730 jours distincts entre le 01/01/2019 et le 31/12/2020, plus le jour des transactions synthétiques (06/12/2026).

## 5. Explication orale (30-60 s)
« La couche Gold est notre entrepôt décisionnel. Nous avons construit un schéma en étoile : une table de faits avec une ligne par transaction, et cinq dimensions — date, heure, carte, client, commerçant. Pour l'analyse multidimensionnelle, nous utilisons un GROUP BY CUBE en Spark SQL : en une requête, on obtient le taux de fraude pour toutes les combinaisons de catégorie, tranche d'âge et période de la journée. On voit par exemple que la nuit concentre 86 % des fraudes et que les achats en ligne la nuit ont un taux de 4,2 %, quarante fois la moyenne de jour. »

## 6. Questions possibles
1. **Différence entre CUBE et ROLLUP ?** — ROLLUP suit une hiérarchie (a, b, c) → (a, b) → (a) → () ; CUBE calcule toutes les combinaisons (2ⁿ).
2. **À quoi sert GROUPING_ID ?** — À distinguer un NULL « toutes les valeurs » (agrégé) d'un vrai NULL dans les données, et à filtrer un niveau d'agrégation.
3. **Pourquoi une étoile et pas une table plate ?** — Moins de redondance, dimensions réutilisables, requêtes et tableaux de bord plus simples, modèle standard du décisionnel.
4. **Les dimensions sont-elles historisées (SCD) ?** — Non : `dim_card` donne l'état courant (type 1). L'historique complet des changements reste disponible en Bronze (CDC) ; un SCD type 2 serait une amélioration.
5. **Pourquoi recalculer Gold entièrement ?** — C'est simple, sûr (atomique avec Delta) et rapide à notre volume ; c'est aussi la logique Kappa : la vérité est en amont, Gold est une vue recalculable.

## 7. Pièges rencontrés
- `dim_date` à 731 lignes alors que 2019-2020 comptent 731 jours : en réalité le dataset couvre 730 jours distincts, le 731e est la date des transactions synthétiques. Vérifié, pas une erreur.
- `kpi_daily.nb_alertes` dépend de `gold.fraud_alerts`, produit **après** Gold par le scoring : le job gère l'absence de la table (0) ; dans le DAG quotidien, Gold est relancé après le scoring.

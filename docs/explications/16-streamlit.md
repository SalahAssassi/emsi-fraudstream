# 16 — Streamlit : interface de présentation

## 1. En une phrase
L'interface Streamlit réunit en sept pages les résultats réels de la plateforme (indicateurs, cube, alertes, modèle, flux, gouvernance), en lecture seule.

## 2. Pourquoi ce choix
Nous avons choisi Streamlit parce que l'application s'écrit entièrement en Python, le langage du reste du projet, et qu'elle peut combiner des sources que Superset et Grafana ne réunissent pas : Delta, MLflow, Kafka et nos fichiers de gouvernance.

| Outil | Public | Rôle |
|---|---|---|
| **Superset** | analystes | explorer les données en SQL et créer ses propres graphiques |
| **Grafana** | exploitants | surveiller la plateforme : retard, latence, mémoire |
| **Streamlit** | décideurs, jury | parcourir le projet de bout en bout, avec un cube interactif |

## 3. Comment ça marche
```
Gold (Delta, MinIO) --deltalake + DuckDB--┐
Journaux Delta Bronze / Silver -----------┤
MLflow (API REST) ------------------------┼--> sources.py --> pages/*.py --> navigateur (port 8501)
Kafka (offsets) --------------------------┤
governance/ (YAML, Markdown) -------------┘
```

| Fichier | Rôle |
|---|---|
| `apps/streamlit/app.py` | point d'entrée et page d'accueil |
| `apps/streamlit/sources.py` | toutes les lectures de données |
| `apps/streamlit/ui.py` | menu, graphiques, formats français, message « non disponible » |
| `apps/streamlit/pages/` | une page par fichier |

Lignes clés de `sources.py` :
```python
@st.cache_data(ttl=300)                       # le résultat est gardé 5 minutes : on ne relit pas MinIO à chaque clic
def table(couche, nom):
    jeu = ouvrir(couche, nom).to_pyarrow_dataset()        # deltalake lit le journal Delta, sans Spark ni JVM
```
```python
con.register("fact_transactions", ...scanner(columns=[...], batch_size=50_000))   # 6 colonnes, par petits lots
con.execute("... GROUP BY CUBE (categorie, periode)")     # DuckDB calcule tous les niveaux de regroupement
```
```python
n = t.count()     # somme des numRecords du journal Delta : compte 1,85 M de lignes sans lire une seule donnée
```
Si une source ne répond pas, `sources.py` lève `SourceIndisponible` et `ui.disponible()` affiche le profil Docker à lancer. Aucun chiffre de remplacement n'est inventé.

**Protection des données :**
- le compte MinIO `restitution` n'a pas le droit de lire les données Bronze et Silver (D45) ;
- les colonnes `card_hash`, `client_id` et `details` ne sont jamais chargées par les pages ;
- la fonction `pan()` n'affiche un numéro de carte que s'il est au format masqué 6+4.

## 4. Ce que nous avons testé
Preuve 28 (26/12) :
- les 7 pages s'affichent avec les données réelles, sans erreur ;
- avec MinIO, Kafka et MLflow injoignables, chaque page concernée affiche un message clair ;
- aucun numéro de carte en clair ni colonne nominative dans les textes et les tableaux ;
- lecture des données Bronze et Silver refusée par MinIO (403) ;
- filtres du cube, des alertes et des dates, y compris sans résultat ;
- le total du cube égale celui de la table de faits : 1 854 214 transactions, 9 675 fraudes.

**Non testé :** le débit Kafka avec le générateur en marche. Il était arrêté, donc le débit mesuré est 0.

## 5. Explication orale (30 à 60 secondes)
« Pour présenter nos résultats, nous avons développé une interface en Streamlit. Elle ne calcule pas la fraude : elle lit ce que Spark a déjà produit dans la couche Gold. Nous lisons les tables Delta directement avec une petite bibliothèque Python, sans relancer Spark, ce qui tient dans moins de 512 mégaoctets. Sur la page Cube, on choisit ses axes et ses filtres, et un seul GROUP BY CUBE calcule tous les totaux en une seconde environ. L'interface respecte le RGPD : son compte ne peut pas ouvrir les données brutes, et les numéros de carte sont toujours masqués. Enfin, si un service est arrêté, la page le dit clairement au lieu d'afficher un faux chiffre. »

## 6. Questions possibles
1. **Pourquoi Streamlit alors que vous avez déjà Superset ?** — Superset sert à explorer des tables SQL. Streamlit réunit aussi MLflow, Kafka et la gouvernance dans un même parcours.
2. **Pourquoi ne pas utiliser Spark pour lire Gold ?** — Une session Spark demande plusieurs Go de RAM. `deltalake` et DuckDB lisent les mêmes fichiers dans un conteneur de 512 Mo.
3. **Les données sont-elles en temps réel ?** — Les compteurs Kafka et Delta, oui, toutes les 10 à 20 secondes. Les indicateurs Gold changent quand Spark les recalcule. Les alertes suivent le scoring, avec 5 minutes de cache au plus.
4. **Comment garantissez-vous qu'aucun numéro de carte n'apparaît ?** — Trois barrières : la pseudonymisation dès Silver, un compte MinIO sans accès aux données brutes, et un contrôle du format masqué avant l'affichage. Un test automatique le vérifie.
5. **Pourquoi l'AUC-ROC est-elle presque parfaite pour tous les modèles ?** — Les fraudes sont rares (0,52 %), donc les nombreux vrais négatifs gonflent cette mesure. L'AUC-PR les distingue mieux : 0,31 pour la régression logistique, 0,87 pour le Random Forest.

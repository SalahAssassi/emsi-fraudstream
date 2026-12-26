import datetime as dt

import pandas as pd
import streamlit as st

import sources
from ui import barres, carte_chaleur, disponible, dollars, entete, nombre

entete("Cube d'analyse", "Un seul `GROUP BY CUBE` calcule tous les niveaux de regroupement des axes choisis, "
       "du détail au total général.")
AXES = {"categorie": "Catégorie", "etat": "État", "tranche_age": "Tranche d'âge",
        "periode": "Moment de la journée", "annee": "Année"}
TOUS = "(tous)"
MOMENTS = ["nuit", "matin", "apres-midi", "soir"]

with disponible():
    categories = sorted(sources.table("gold", "agg_categorie")["categorie"])
    etats = sorted(sources.table("gold", "agg_etat")["etat"])
    bornes = sources.table("gold", "kpi_daily")["date"]
    c = st.columns([3, 3, 3, 3])
    axes = c[0].multiselect("Axes (1 à 3)", list(AXES), ["categorie", "periode"], format_func=AXES.get, max_selections=3)
    cat = c[1].multiselect("Catégories", categories, placeholder="Toutes")
    eta = c[2].multiselect("États", etats, placeholder="Tous")
    per = c[3].date_input("Période", (bornes.min(), min(bornes.max(), dt.date(2020, 12, 31))),
                          min_value=bornes.min(), max_value=bornes.max(), format="DD/MM/YYYY")
    if not axes or len(per) != 2:
        st.info("Choisir au moins un axe et une période complète.")
        st.stop()
    cle = [int(x.strftime("%Y%m%d")) for x in per]
    r = sources.cube(tuple(axes), tuple(cat), tuple(eta), *cle)
    total = r[r["niveau"] == 2 ** len(axes) - 1].iloc[0]
    if not total["nb_transactions"]:
        st.info("Aucune transaction ne correspond à ces filtres.")
        st.stop()

    m = st.columns(4)
    m[0].metric("Transactions", nombre(total["nb_transactions"]))
    m[1].metric("Fraudes", nombre(total["nb_fraudes"]))
    m[2].metric("Taux de fraude", f"{nombre(total['taux_fraude_pct'], 2)} %")
    m[3].metric("Montant fraudé", dollars(total["montant_fraude"]))

    # GROUPING_ID : un bit par axe, à 1 quand l'axe est agrégé ; le premier axe est le bit de poids fort.
    def niveau(gardes):
        return sum(2 ** (len(axes) - 1 - i) for i, a in enumerate(axes) if a not in gardes)

    if len(axes) == 1:
        st.subheader(f"Taux de fraude par {AXES[axes[0]].lower()}")
        barres(r[r["niveau"] == 0].assign(**{axes[0]: lambda x: x[axes[0]].astype(str)}), axes[0],
               "taux_fraude_pct", lambda v: f"{nombre(v, 2)} %", True, "Taux de fraude (%)")
    else:
        y, x = axes[:2]
        st.subheader(f"Taux de fraude : {AXES[y].lower()} × {AXES[x].lower()}")
        croise = r[r["niveau"] == niveau([y, x])]
        taux = croise.pivot(index=y, columns=x, values="taux_fraude_pct")
        vol = croise.pivot(index=y, columns=x, values="nb_transactions")
        if "periode" in (x, y):                 # ordre chronologique plutôt qu'alphabétique
            axe = "columns" if x == "periode" else "index"
            presents = [p for p in MOMENTS if p in getattr(taux, axe)]
            taux, vol = taux.reindex(**{axe: presents}), vol.reindex(**{axe: presents})
        carte_chaleur(taux.values, [str(v) for v in taux.columns], [str(v) for v in taux.index],
                      "<b>%{y} · %{x}</b><br>%{z:.2f} % de fraude<br>%{customdata:,} transactions", "Taux (%)",
                      hauteur=max(260, 26 * len(taux) + 80), customdata=vol.values)
        st.caption("Un taux élevé sur peu de transactions est fragile : le volume s'affiche au survol.")

    st.subheader("Résultat du cube")
    vues = {0: "Détail complet"}
    for n in range(1, 2 ** len(axes)):
        gardes = [AXES[a] for i, a in enumerate(axes) if not n >> (len(axes) - 1 - i) & 1]
        vues[n] = "Par " + " × ".join(g.lower() for g in gardes) if gardes else "Total général"
    choix = st.selectbox("Niveau de regroupement", [None, *vues], format_func=lambda n: "Tous les niveaux" if n is None else vues[n])
    vue = r if choix is None else r[r["niveau"] == choix]
    vue = vue.sort_values(["niveau", "taux_fraude_pct"], ascending=[False, False]).copy()
    for a in axes:
        vue[a] = vue[a].map(lambda v: TOUS if pd.isna(v) else str(int(v)) if a == "annee" else v)
    st.dataframe(vue.drop(columns="niveau"), hide_index=True, width="stretch", column_config={
        **AXES,
        "nb_transactions": st.column_config.NumberColumn("Transactions", format="localized"),
        "nb_fraudes": st.column_config.NumberColumn("Fraudes", format="localized"),
        "taux_fraude_pct": st.column_config.NumberColumn("Taux de fraude (%)", format="%.2f"),
        "montant_total": st.column_config.NumberColumn("Montant total ($)", format="localized"),
        "montant_fraude": st.column_config.NumberColumn("Montant fraudé ($)", format="localized")})
    st.caption(f"{nombre(len(vue))} lignes. « {TOUS} » : axe agrégé par le cube. Requête exécutée par DuckDB sur "
               "`gold.fact_transactions` et ses dimensions.")

import datetime as dt

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import sources
from ui import BLEU, barres, carte_chaleur, disponible, dollars, entete, nombre, tracer

entete("Pilotage", "Indicateurs de fraude calculés par Spark dans la couche Gold.")
JOURS = {2: "Lundi", 3: "Mardi", 4: "Mercredi", 5: "Jeudi", 6: "Vendredi", 7: "Samedi", 1: "Dimanche"}
VOLUME_MIN = 1000

with disponible():
    kpi = sources.table("gold", "kpi_daily")
    kpi["date"] = pd.to_datetime(kpi["date"])
    mini, maxi = kpi["date"].min().date(), kpi["date"].max().date()
    c1, c2 = st.columns([2, 3])
    periode = c1.date_input("Période", (mini, min(maxi, dt.date(2020, 12, 31))), min_value=mini, max_value=maxi,
                            format="DD/MM/YYYY",
                            help="Historique : 2019-2020. Les jours de décembre 2026 viennent de notre générateur.")
    pas = c2.segmented_control("Regrouper par", ["Jour", "Semaine", "Mois"], default="Semaine") or "Semaine"
    if len(periode) != 2:
        st.info("Choisir une date de fin.")
        st.stop()
    debut, fin = map(pd.Timestamp, periode)
    k = kpi[kpi["date"].between(debut, fin)]
    if k.empty:
        st.info("Aucune transaction sur cette période.")
        st.stop()

    tx, fraudes = k["nb_transactions"].sum(), k["nb_fraudes"].sum()
    m = st.columns(4)
    m[0].metric("Transactions", nombre(tx))
    m[1].metric("Taux de fraude", f"{nombre(100 * fraudes / tx, 2)} %", help=f"{nombre(fraudes)} fraudes")
    m[2].metric("Montant fraudé", dollars(k["montant_fraude"].sum()))
    with disponible():
        a = sources.table("gold", "fraud_alerts")
        jours = a["trans_ts"].dt.tz_localize(None).dt.normalize()
        vues = a[jours.between(debut, fin) & (a["label_connu"] == 1)]
        m[3].metric("Pertes évitables", dollars(vues["amt"].sum()),
                    help=f"Montant des {nombre(len(vues))} fraudes réelles ayant déclenché une alerte, si chaque "
                         "alerte bloquait la transaction. Le scoring ne couvre que les transactions à partir du "
                         f"{jours.min():%d/%m/%Y} (jeu de test et flux).")

    st.subheader(f"Taux de fraude par {pas.lower()}")
    serie = (k.groupby(k["date"].dt.to_period({"Jour": "D", "Semaine": "W", "Mois": "M"}[pas]).dt.start_time)
             [["nb_transactions", "nb_fraudes"]].sum())
    serie["taux"] = 100 * serie["nb_fraudes"] / serie["nb_transactions"]
    # Les périodes sans transaction restent vides : la ligne ne relie pas 2020 à 2026.
    serie = serie.asfreq({"Jour": "D", "Semaine": "W-MON", "Mois": "MS"}[pas])
    fig = go.Figure(go.Scatter(x=serie.index, y=serie["taux"], mode="lines" if len(k) > 40 else "lines+markers",
                               line=dict(color=BLEU, width=2), marker_size=8, connectgaps=False,
                               customdata=serie[["nb_fraudes", "nb_transactions"]],
                               hovertemplate="%{x|%d/%m/%Y}<br><b>%{y:.2f} %</b><br>%{customdata[0]:,} fraudes sur "
                                             "%{customdata[1]:,}<extra></extra>"))
    fig.update_yaxes(title="Taux de fraude (%)", rangemode="tozero")
    fig.update_xaxes(tickformat="%m/%Y" if (fin - debut).days > 60 else "%d/%m/%Y", showgrid=False)
    tracer(fig, hovermode="x")

st.divider()
st.markdown("Les répartitions ci-dessous portent sur **toute la période** ; "
            "pour les filtrer par date, utiliser le cube d'analyse.")
g, d = st.columns(2)
with g, disponible():
    st.subheader("Par catégorie")
    barres(sources.table("gold", "agg_categorie"), "categorie", "taux_fraude_pct",
           lambda v: f"{nombre(v, 2)} %", True, "Taux de fraude (%)")
with d, disponible():
    st.subheader("Par État (15 taux les plus élevés)")
    etats = sources.table("gold", "agg_etat")
    exclus = etats[etats["nb_transactions"] < VOLUME_MIN]
    barres(etats[etats["nb_transactions"] >= VOLUME_MIN].nlargest(15, "taux_fraude_pct"), "etat",
           "taux_fraude_pct", lambda v: f"{nombre(v, 2)} %", True, "Taux de fraude (%)")
    if len(exclus):
        detail = ", ".join(f"{r.etat} ({r.nb_fraudes} fraudes sur {r.nb_transactions})" for r in exclus.itertuples())
        st.caption(f"États de moins de {nombre(VOLUME_MIN)} transactions écartés, leur taux n'est pas significatif : {detail}.")

with disponible():
    st.subheader("Par heure et jour de la semaine")
    h = sources.table("gold", "agg_heatmap")
    taux = h.pivot(index="jour_semaine", columns="heure", values="taux_fraude_pct").reindex(JOURS)
    vol = h.pivot(index="jour_semaine", columns="heure", values="nb_transactions").reindex(JOURS)
    carte_chaleur(taux.values, [f"{x} h" for x in taux.columns], list(JOURS.values()),
                  "<b>%{y}, %{x}</b><br>%{z:.2f} % de fraude<br>%{customdata:,} transactions", "Taux (%)",
                  customdata=vol.values)

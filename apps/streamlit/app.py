"""Interface Streamlit de FraudStream : point d'entrée et page d'accueil.

Lancement : docker compose --profile core --profile viz up -d streamlit  ->  http://localhost:8501
"""
import streamlit as st

import sources
from ui import entete

entete("FraudStream", "Plateforme décisionnelle Big Data de détection de fraude bancaire en temps réel. "
       "Chaque transaction traverse un seul flux : elle est ingérée, contrôlée, pseudonymisée, "
       "puis scorée par un modèle de machine learning.")

st.subheader("Architecture Kappa")
st.graphviz_chart("""
digraph {
  rankdir=LR; bgcolor="transparent"; nodesep=0.25; ranksep=0.45;
  node [shape=box style="rounded,filled" fillcolor="#f5f6f8" color="#c2c2c2" fontname="Segoe UI" fontsize=12 fontcolor="#191919"];
  edge [color="#666666" fontname="Segoe UI" fontsize=10 fontcolor="#666666"];
  gen [label="Générateur Python\\ntransactions"]; pg [label="PostgreSQL\\nclients, cartes"];
  kafka [label="Kafka\\njournal rejouable" fillcolor="#cce3fd"];
  subgraph cluster_lac { label="Delta Lake sur MinIO (Spark Structured Streaming)"; fontname="Segoe UI"; fontsize=12;
    fontcolor="#666666"; color="#c2c2c2"; style=rounded;
    bronze [label="Bronze\\nbrut" fillcolor="#cce3fd"]; silver [label="Silver\\nvalidé, pseudonymisé" fillcolor="#cce3fd"];
    gold [label="Gold\\nétoile, cube, alertes" fillcolor="#cce3fd"]; }
  ml [label="Spark ML + MLflow\\nscoring"]; rest [label="Superset, Streamlit\\nrestitution"];
  gen -> kafka; pg -> kafka [label="CDC Debezium"]; kafka -> bronze -> silver -> gold;
  gold -> ml [dir=both]; gold -> rest; ml -> kafka [label="fraud.alerts" constraint=false style=dashed];
}""", width="stretch")
st.caption("Kappa : un seul chemin de traitement. Pour appliquer une nouvelle règle, on rejoue le journal Kafka "
           "au lieu de maintenir une chaîne batch séparée.")

st.subheader("État des composants")
etats = sources.etat_composants()
st.markdown(f"**{sum(c['ok'] for c in etats)} composants sur {len(etats)}** répondent. "
            "Les profils Docker sont lancés à la demande pour tenir dans 12 Go de RAM.")
for i in range(0, len(etats), 4):
    for colonne, c in zip(st.columns(4), etats[i:i + 4]):
        with colonne.container(border=True):
            st.markdown(f"**{c['nom']}**")
            if c["ok"]:
                st.badge("Disponible", icon=":material/check:", color="green")
            else:
                st.badge("Arrêté", icon=":material/close:", color="red")
            st.caption(f"{c['role']} · profil `{c['profil']}`")

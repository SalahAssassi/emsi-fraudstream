import os
import re

import pandas as pd
import streamlit as st

import sources
from ui import disponible, entete

entete("Gouvernance", "Données personnelles, lignage et règles RGPD, lus dans le dossier `governance/` du projet.")
COULEURS = {"bronze": "#f6d9c9", "silver": "#e7e7e7", "gold": "#fbe7b4"}


def sections(fichier):
    """Découpe un document Markdown en {titre de niveau 2: contenu}."""
    chemin = os.path.join(os.path.dirname(sources.CATALOGUE), "..", fichier)
    try:
        with open(chemin, encoding="utf-8") as f:
            morceaux = re.split(r"^## (?:\d+\. )?", f.read(), flags=re.M)[1:]
    except OSError as e:
        raise sources.SourceIndisponible(f"document governance/{fichier}", None) from e
    return {m.split("\n", 1)[0].strip(): m.split("\n", 1)[1] for m in morceaux}


colonnes = None
with disponible():
    tables = sources.catalogue()["tables"]
    colonnes = pd.DataFrame([
        {"couche": t.split(".")[0], "table": t, "colonne": c,
         "etiquettes": (str(d or "").split("|")[0]).split(), "description": str(d or "").partition("|")[2].strip()}
        for t, info in tables.items() for c, d in info["colonnes"].items()])
    directes = colonnes[colonnes["etiquettes"].map(lambda e: "PII.direct" in e)]
    hors_bronze = directes[directes["couche"] != "bronze"]
    m = st.columns(4)
    m[0].metric("Tables cataloguées", len(tables))
    m[1].metric("Colonnes documentées", len(colonnes))
    m[2].metric("Colonnes PII directes, Bronze", len(directes) - len(hors_bronze))
    m[3].metric("Colonnes PII directes, Silver et Gold", len(hors_bronze))
    if hors_bronze.empty:
        st.success("Selon le catalogue, aucune donnée directement identifiante ne sort de Bronze.", icon=":material/verified_user:")
    else:
        st.error("Colonnes directement identifiantes hors Bronze : " + ", ".join(hors_bronze["table"] + "." + hors_bronze["colonne"]))

o1, o2, o3, o4 = st.tabs(["Traitement des données personnelles", "Lignage", "Règles RGPD", "Catalogue"])
with o1, disponible():
    registre = sections("rgpd/registre.md")
    st.markdown(registre["Données traitées et classification"])
with o2, disponible():
    liens, noeuds = [], {}
    for t, info in sources.catalogue()["tables"].items():
        for s in info.get("sources") or []:
            liens.append(f'"{s}" -> "{t}";')
            for x in (s, t):
                noeuds[x] = COULEURS.get(x.split(".")[0], "#cce3fd")
    st.graphviz_chart('digraph { rankdir=LR; bgcolor="transparent"; ranksep=1; nodesep=0.12;'
                      'node [shape=box style="rounded,filled" color="#c2c2c2" fontname="Segoe UI" fontsize=11];'
                      'edge [color="#9c9c9c" arrowsize=0.6];'
                      + "".join(f'"{n}" [fillcolor="{c}"];' for n, c in noeuds.items()) + "".join(liens) + "}",
                      width="stretch")
    st.caption("Sources externes (bleu) → Bronze → Silver → Gold. Généré depuis `catalogue.yaml`, vérifié contre les schémas Delta par `build_catalogue.py`.")
with o3, disponible():
    registre = sections("rgpd/registre.md")
    for titre in ["Mesures de sécurité", "Droits des personnes", "Durées de conservation"]:
        st.subheader(titre)
        st.markdown(registre[titre])
    st.subheader("Qui voit quoi")
    st.markdown(sections("roles.md")["Matrice des droits"])
with o4:
    if colonnes is None:
        st.info("Catalogue non disponible.")
        st.stop()
    c = st.columns(2)
    couche = c[0].segmented_control("Couche", ["bronze", "silver", "gold"], default="gold")
    pii = c[1].toggle("Colonnes sensibles seulement", True)
    vue = colonnes[colonnes["couche"] == couche] if couche else colonnes
    if pii:
        vue = vue[vue["etiquettes"].map(lambda e: any(x.startswith("PII") or x == "pseudonymise" for x in e))]
    st.dataframe(vue.drop(columns="couche"), hide_index=True, width="stretch", column_config={
        "table": "Table", "colonne": "Colonne", "etiquettes": st.column_config.ListColumn("Étiquettes"), "description": "Description"})

import streamlit as st

import sources
from ui import MOTIFS, barres, disponible, dollars, entete, nombre, pan

entete("Alertes", "Transactions signalées par le modèle en production ou par les règles métier "
       "(carte bloquée, plafond dépassé). Le numéro de carte est masqué.")
ORIGINES = {"batch": "Lot (test 2020)", "stream": "Flux"}
MAX_LIGNES = 500

with disponible():
    a = sources.table("gold", "fraud_alerts")
    seuil = float(a.sort_values("alerte_creee_le")["seuil"].iloc[-1])
    c = st.columns([3, 3, 3, 3])
    mini = c[0].slider("Score minimal", 0.0, 1.0, seuil, 0.01,
                       help=f"Seuil du modèle : {nombre(seuil, 2)}. À 0, on voit aussi les alertes levées par les seules règles métier.")
    motifs = c[1].multiselect("Motifs", list(MOTIFS), format_func=MOTIFS.get, placeholder="Tous")
    cat = c[2].multiselect("Catégories", sorted(a["category"].unique()), placeholder="Toutes")
    ori = c[3].multiselect("Origine", list(ORIGINES), format_func=ORIGINES.get, placeholder="Toutes")
    v = a[a["score"] >= mini]
    if motifs:
        v = v[v["motifs"].map(lambda m: bool(set(m) & set(motifs)))]
    if cat:
        v = v[v["category"].isin(cat)]
    if ori:
        v = v[v["mode"].isin(ori)]
    if v.empty:
        st.info("Aucune alerte ne correspond à ces filtres.")
        st.stop()

    vraies = v[v["label_connu"] == 1]
    m = st.columns(4)
    m[0].metric("Alertes", nombre(len(v)), help=f"Sur {nombre(len(a))} alertes enregistrées")
    m[1].metric("Fraudes confirmées", nombre(len(vraies)), help="Selon l'étiquette du jeu de données")
    m[2].metric("Part de vraies fraudes", f"{nombre(100 * len(vraies) / len(v), 1)} %")
    m[3].metric("Montant des vraies fraudes", dollars(vraies["amt"].sum()))

    st.subheader("Dernières alertes")
    t = v.sort_values("trans_ts", ascending=False).head(MAX_LIGNES).copy()
    t["cc_masked"] = t["cc_masked"].map(pan)
    t["motifs"] = t["motifs"].map(lambda ms: ", ".join(MOTIFS.get(x, x) for x in ms))
    t["mode"] = t["mode"].map(lambda x: ORIGINES.get(x, x))
    t["label_connu"] = t["label_connu"].map({1: "Fraude", 0: "Normale"})
    st.dataframe(t[["trans_ts", "cc_masked", "amt", "category", "score", "motifs", "label_connu", "mode"]],
                 hide_index=True, width="stretch", height=430, column_config={
        "trans_ts": st.column_config.DatetimeColumn("Heure (UTC)", format="DD/MM/YYYY HH:mm:ss", timezone="UTC"),
        "cc_masked": "Carte (masquée)", "category": "Catégorie", "motifs": "Motifs",
        "amt": st.column_config.NumberColumn("Montant ($)", format="%.2f"),
        "score": st.column_config.ProgressColumn("Score", format="%.2f", min_value=0, max_value=1),
        "label_connu": "Étiquette réelle", "mode": "Origine"})
    if len(v) > MAX_LIGNES:
        st.caption(f"Les {MAX_LIGNES} plus récentes sur {nombre(len(v))}.")

    st.subheader("Alertes par motif")
    n = v["motifs"].explode().map(lambda x: MOTIFS.get(x, x)).value_counts().rename_axis("motif").reset_index(name="nb")
    barres(n, "motif", "nb", nombre, False, "Nombre d'alertes")
    st.caption("Une alerte peut avoir plusieurs motifs.")

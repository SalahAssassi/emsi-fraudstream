import time

import streamlit as st

import sources
from ui import barres, disponible, entete, nombre

entete("Flux temps réel", "Volumes à chaque étape : messages dans Kafka, puis lignes dans les couches Delta. "
       "Seuls les compteurs sont lus, jamais le contenu des messages.")
auto = st.toggle("Rafraîchir toutes les 10 secondes", True)


@st.fragment(run_every=10 if auto else None)
def flux():
    st.subheader("Topics Kafka")
    with disponible():
        o, maintenant = sources.offsets(), time.time()
        avant = st.session_state.get("offsets_precedents")
        st.session_state["offsets_precedents"] = (maintenant, dict(zip(o["topic"], o["ecrits"])))
        # Débit réel : différence d'offsets entre deux lectures, divisée par le temps écoulé.
        o["debit"] = [(e - avant[1].get(t, e)) / (maintenant - avant[0]) if avant else None
                      for t, e in zip(o["topic"], o["ecrits"])]
        m = st.columns(3)
        m[0].metric("Débit actuel", "mesure en cours" if avant is None else f"{nombre(o['debit'].sum(), 1)} msg/s")
        m[1].metric("Messages de la dernière heure", nombre(o["derniere_heure"].sum()))
        m[2].metric("Messages écrits depuis l'origine", nombre(o["ecrits"].sum()))
        st.dataframe(o if avant else o.drop(columns="debit"), hide_index=True, width="stretch", column_config={
            "topic": "Topic", "partitions": "Partitions",
            "ecrits": st.column_config.NumberColumn("Écrits depuis l'origine", format="localized"),
            "conserves": st.column_config.NumberColumn("Encore conservés", format="localized"),
            "derniere_heure": st.column_config.NumberColumn("Dernière heure", format="localized"),
            "debit": st.column_config.NumberColumn("Débit (msg/s)", format="%.1f")})
        st.caption("Un débit nul signifie que le générateur est arrêté. `fraud.alerts` ne garde ses messages que "
                   "7 jours ; l'historique complet des alertes reste dans `gold.fraud_alerts`.")

    st.subheader("Couches Delta")
    with disponible():
        v = sources.volumes()
        n = v.set_index(["couche", "table"])["lignes"]
        val = lambda cle: "n. d." if n[cle] != n[cle] else nombre(n[cle])
        m = st.columns(4)
        m[0].metric("Transactions Bronze", val(("bronze", "transactions")))
        m[1].metric("Transactions Silver", val(("silver", "transactions")))
        m[2].metric("Transactions Gold", val(("gold", "fact_transactions")))
        m[3].metric("En quarantaine", val(("silver", "transactions_rejected")))
        st.dataframe(v, hide_index=True, width="stretch", column_config={
            "couche": "Couche", "table": "Table", "version": "Version Delta",
            "lignes": st.column_config.NumberColumn("Lignes", format="localized"),
            "derniere_ecriture": st.column_config.DatetimeColumn("Dernière écriture (UTC)", format="DD/MM/YYYY HH:mm", timezone="UTC")})
        st.caption("Bronze garde tout, y compris les doublons et les lignes invalides. Gold est recalculée par lot : "
                   "elle peut avoir du retard sur Silver jusqu'à la prochaine exécution de `gold.py`.")


flux()

st.subheader("Qualité : Great Expectations")
g, d = st.columns([2, 3])
with g, disponible():
    st.markdown("**Motifs de mise en quarantaine**")
    q = sources.table("silver", "transactions_rejected")
    if q.empty:
        st.info("Aucune ligne en quarantaine.")
    else:
        n = q["rejection_reasons"].explode().value_counts().rename_axis("motif").reset_index(name="nb")
        barres(n, "motif", "nb", nombre, False, "Nombre de lignes")
        st.caption("Une ligne peut enfreindre plusieurs règles.")
with d, disponible():
    st.markdown("**Contrôles, tous micro-lots confondus**")
    r = sources.table("silver", "quality_results")
    r = r.groupby(["column", "expectation"], as_index=False)[["element_count", "unexpected_count"]].sum()
    r["conforme"] = 100 * (1 - r["unexpected_count"] / r["element_count"].clip(lower=1))
    r["expectation"] = r["expectation"].str.removeprefix("expect_column_values_to_")
    st.dataframe(r.sort_values("conforme"), hide_index=True, width="stretch", height=430, column_config={
        "column": "Colonne", "expectation": "Règle",
        "element_count": st.column_config.NumberColumn("Lignes contrôlées", format="localized"),
        "unexpected_count": st.column_config.NumberColumn("Non conformes", format="localized"),
        "conforme": st.column_config.NumberColumn("Conformité (%)", format="%.4f")})

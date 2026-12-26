import plotly.graph_objects as go
import streamlit as st

import sources
from ui import COULEURS_MODELES, ENCRE, NOMS_MODELES, RAMPE, disponible, entete, nombre, tracer

entete("Modèle ML", "Comparaison des trois modèles Spark ML sur le jeu de test, jamais vu à l'entraînement. "
       "L'AUC-PR est la mesure principale, car la fraude est très rare.")
MESURES = {"test_auc_pr": "AUC-PR", "test_auc_roc": "AUC-ROC", "test_precision": "Précision",
           "test_rappel": "Rappel", "test_f1": "F1"}

with disponible():
    prod = None
    try:
        runs, prod = sources.mlflow_runs()
        runs = runs.dropna(subset=["modele", *MESURES]).sort_values("debut")
        source = "MLflow"
    except sources.SourceIndisponible:
        runs = sources.table("gold", "ml_metrics").sort_values("trained_at")
        source = "la table `gold.ml_metrics`"
        st.warning("MLflow est arrêté : la version en production n'est pas affichée et les métriques viennent de "
                   "`gold.ml_metrics`. Pour tout voir : `docker compose --profile core --profile mlops up -d mlflow`",
                   icon=":material/cloud_off:")
    if runs.empty:
        st.info("Aucun entraînement terminé : lancer `train.py`.")
        st.stop()
    derniers = runs.groupby("modele").tail(1).set_index("modele")
    ordre = [x for x in NOMS_MODELES if x in derniers.index]

    if prod:
        m = st.columns([2, 1, 1, 1])
        m[0].metric("Modèle en production", NOMS_MODELES.get(prod.get("modele"), prod.get("modele", "?")))
        m[1].metric("Version du registre", f"v{prod['version']}")
        m[2].metric("Seuil retenu", prod.get("seuil", "?").replace(".", ","),
                    help="Choisi sur la validation pour maximiser le F1, puis appliqué tel quel au test.")
        ligne = runs[runs["run_id"] == prod["run_id"]]
        if len(ligne):
            m[3].metric("AUC-PR (test)", nombre(ligne["test_auc_pr"].iloc[0], 3))

    st.subheader("Comparaison des modèles")
    fig = go.Figure([go.Bar(name=NOMS_MODELES[x], x=list(MESURES.values()), y=derniers.loc[x, list(MESURES)],
                            marker=dict(color=COULEURS_MODELES[x], cornerradius=4),
                            text=[nombre(v, 3) for v in derniers.loc[x, list(MESURES)]], textposition="outside",
                            textfont_color=ENCRE, hovertemplate="<b>%{fullData.name}</b><br>%{x} : %{y:.4f}<extra></extra>")
                     for x in ordre])
    fig.update_yaxes(range=[0, 1.1], tickvals=[0, .25, .5, .75, 1])
    fig.update_xaxes(showgrid=False)
    tracer(fig, barmode="group", bargroupgap=0.08, legend=dict(orientation="h", y=1.12, x=0))
    tableau = derniers.loc[ordre, ["val_auc_pr", *MESURES, "seuil", "duree_entrainement_s"]].reset_index()
    tableau["modele"] = tableau["modele"].map(NOMS_MODELES)
    f4 = lambda t: st.column_config.NumberColumn(t, format="%.4f")
    st.dataframe(tableau, hide_index=True, width="stretch", column_config={
        "modele": "Modèle", "val_auc_pr": f4("AUC-PR (validation)"), **{k: f4(t) for k, t in MESURES.items()},
        "seuil": st.column_config.NumberColumn("Seuil", format="%.2f"),
        "duree_entrainement_s": st.column_config.NumberColumn("Entraînement (s)", format="%.0f")})
    st.caption(f"Dernier entraînement de chaque modèle, lu dans {source}. Le modèle est choisi sur l'AUC-PR de "
               "**validation** ; choisir sur le test biaiserait la mesure finale.")

    st.subheader("Matrice de confusion (test)")
    defaut = ordre.index(prod["modele"]) if prod and prod.get("modele") in ordre else 0
    g, d = st.columns([3, 2])
    with d:
        choix = st.radio("Modèle", ordre, defaut, format_func=NOMS_MODELES.get)
        r = derniers.loc[choix]
        st.markdown(f"Au seuil **{nombre(r['seuil'], 2)}**, le modèle détecte **{nombre(r['test_tp'])}** fraudes sur "
                    f"{nombre(r['test_tp'] + r['test_fn'])}, en manque **{nombre(r['test_fn'])}** et lève "
                    f"**{nombre(r['test_fp'])}** fausses alertes.")
    with g:
        mat = [[r["test_tn"], r["test_fp"]], [r["test_fn"], r["test_tp"]]]
        parts = [[100 * v / sum(l) for v in l] for l in mat]
        noms = [["Vrais négatifs", "Fausses alertes"], ["Fraudes manquées", "Fraudes détectées"]]
        fig = go.Figure(go.Heatmap(z=parts, x=["Prédit normal", "Prédit fraude"], y=["Réellement normal", "Réellement fraude"],
                                   zmin=0, zmax=100, colorscale=RAMPE, showscale=False, xgap=2, ygap=2, customdata=mat,
                                   hovertemplate="%{y}, %{x}<br>%{customdata:,.0f} transactions<br>%{z:.2f} % de la ligne<extra></extra>"))
        for i in range(2):
            for j in range(2):
                fig.add_annotation(x=j, y=i, showarrow=False, text=f"<b>{nombre(mat[i][j])}</b><br>{noms[i][j]}",
                                   font=dict(size=15, color="#ffffff" if parts[i][j] > 50 else ENCRE))
        fig.update_xaxes(showgrid=False, side="top")
        fig.update_yaxes(showgrid=False, autorange="reversed")
        tracer(fig, hauteur=300)
        st.caption("Couleur : part de chaque ligne.")

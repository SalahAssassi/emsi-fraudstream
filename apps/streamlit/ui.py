"""Éléments d'affichage communs : messages « non disponible », formats français, style des graphiques."""
import re
from contextlib import contextmanager

import plotly.graph_objects as go
import streamlit as st

from sources import SourceIndisponible

BLEU, ORANGE, VERT = "#257de0", "#f47230", "#00b894"
ENCRE, ENCRE_2, GRILLE = "#191919", "#666666", "#e7e7e7"
RAMPE = ["#eef5fe", "#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
NOMS_MODELES = {"lr": "Régression logistique", "rf": "Random Forest", "gbt": "Gradient Boosting"}
COULEURS_MODELES = {"lr": ORANGE, "rf": BLEU, "gbt": VERT}
MOTIFS = {"score_ml": "Score du modèle", "carte_bloquee": "Carte bloquée",
          "depassement_plafond": "Plafond dépassé"}
PAN_MASQUE = re.compile(r"^\d{6}\*+\d{4}$")


@contextmanager
def disponible():
    """Remplace un bloc par un message clair si sa source ne répond pas."""
    try:
        yield
    except SourceIndisponible as e:
        if e.profil is None:
            st.warning(f"**Données non disponibles** : {e.source} introuvable dans le projet.", icon=":material/cloud_off:")
            return
        profils = " ".join(f"--profile {p}" for p in e.profil.split(" + "))
        st.warning(f"**Données non disponibles** : {e.source}. Lancer le profil `{e.profil}` : "
                   f"`docker compose {profils} up -d`", icon=":material/cloud_off:")


PAGES = [("app.py", "Accueil", "home"), ("pages/pilotage.py", "Pilotage", "monitoring"),
         ("pages/cube.py", "Cube d'analyse", "deployed_code"), ("pages/alertes.py", "Alertes", "notifications"),
         ("pages/modele.py", "Modèle ML", "model_training"), ("pages/flux.py", "Flux temps réel", "stream"),
         ("pages/gouvernance.py", "Gouvernance", "policy")]


def entete(titre, texte):
    """Première instruction de chaque page : cadre, menu latéral, titre."""
    st.set_page_config(page_title=f"{titre} · FraudStream", page_icon=":material/shield:", layout="wide")
    with st.sidebar:
        for fichier, nom, icone in PAGES:
            st.page_link(fichier, label=nom, icon=f":material/{icone}:")
        st.divider()
        st.caption("Données : jeu public Kaggle « Credit Card Transactions Fraud Detection » (simulé, 2019-2020) "
                   "et transactions de notre générateur (décembre 2026). Aucune personne réelle.")
        if st.button("Actualiser les données", icon=":material/refresh:", width="stretch"):
            st.cache_data.clear()
            st.rerun()
    st.title(titre)
    st.markdown(texte)


def nombre(x, decimales=0):
    """1234567.8 -> « 1 234 568 » (espaces insécables, virgule décimale)."""
    return f"{x:,.{decimales}f}".replace(",", "\u202f").replace(".", ",")


def dollars(x):
    return f"{nombre(x / 1e6, 2)} M$" if abs(x) >= 1e6 else f"{nombre(x)} $"


def pan(valeur):
    """Garde-fou RGPD : seule une valeur au format masqué 6+4 peut être affichée."""
    return valeur if isinstance(valeur, str) and PAN_MASQUE.match(valeur) else "(masqué)"


def tracer(fig, hauteur=340, **layout):
    fig.update_layout(height=hauteur, margin=dict(l=8, r=24, t=12, b=8), separators=",\u202f",
                      paper_bgcolor="#ffffff", plot_bgcolor="#ffffff", bargap=0.35,
                      font=dict(family="system-ui, 'Segoe UI', sans-serif", color=ENCRE_2, size=13),
                      hoverlabel=dict(bgcolor="#ffffff", font_color=ENCRE), **layout)
    fig.update_xaxes(gridcolor=GRILLE, zeroline=False, automargin=True)
    fig.update_yaxes(gridcolor=GRILLE, zeroline=False, automargin=True)
    st.plotly_chart(fig, width="stretch", theme=None, config={"displayModeBar": False})


def barres(df, libelle, valeur, format_texte, survol, titre_axe):
    """Barres horizontales triées, valeur en bout de barre."""
    df = df.sort_values(valeur)
    fig = go.Figure(go.Bar(
        x=df[valeur], y=df[libelle], orientation="h", marker=dict(color=BLEU, cornerradius=4),
        text=[format_texte(v) for v in df[valeur]], textposition="outside", cliponaxis=False,
        textfont_color=ENCRE, customdata=df[["nb_fraudes", "nb_transactions"]] if survol else None,
        hovertemplate=("<b>%{y}</b><br>%{text}" + ("<br>%{customdata[0]:,} fraudes sur %{customdata[1]:,} transactions"
                                                     if survol else "") + "<extra></extra>")))
    fig.update_yaxes(type="category", showgrid=False)
    fig.update_xaxes(title=titre_axe, range=[0, max(df[valeur].max() * 1.15, 1e-9)])
    tracer(fig, hauteur=max(170, 28 * len(df) + 70))


def carte_chaleur(z, x, y, survol, titre_couleur, hauteur=330, customdata=None):
    fig = go.Figure(go.Heatmap(z=z, x=x, y=y, customdata=customdata, colorscale=RAMPE, xgap=2, ygap=2,
                               zmin=0, hovertemplate=survol + "<extra></extra>",
                               colorbar=dict(title=titre_couleur, thickness=12, outlinewidth=0)))
    fig.update_xaxes(showgrid=False, type="category")
    fig.update_yaxes(showgrid=False, type="category", autorange="reversed")
    tracer(fig, hauteur=hauteur)

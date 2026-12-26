"""Test de l'interface : exécute chaque page et contrôle qu'elle s'affiche sans erreur ni PAN en clair.

Usage : docker exec fraudstream-streamlit-1 python test_pages.py
Mode dégradé (sources injoignables, sans arrêter de conteneur) :
  docker exec -e S3_ENDPOINT=http://minio:9999 -e KAFKA_BOOTSTRAP=kafka:9999 -e MLFLOW_TRACKING_URI=http://mlflow:5999 fraudstream-streamlit-1 python test_pages.py
"""
import logging
import re
import sys

from streamlit.testing.v1 import AppTest

logging.disable(logging.WARNING)
PAGES = ["accueil", "pilotage", "cube", "alertes", "modele", "flux", "gouvernance"]
PAN_EN_CLAIR = re.compile(r"(?<![\d.])\d{12,19}(?![\d.])")
COLONNES_INTERDITES = {"cc_num", "card_hash", "first", "last", "street", "dob"}
echecs = 0
for page in PAGES:
    a = AppTest.from_file("app.py", default_timeout=40).run()
    if page != "accueil":
        a.switch_page(f"pages/{page}.py").run()
    textes = [str(e.value) for genre in ("markdown", "caption", "metric", "warning") for e in getattr(a, genre)]
    tableaux = [d.value for d in a.dataframe]
    texte = " ".join(textes + [t.to_csv() for t in tableaux])
    fuites = len(PAN_EN_CLAIR.findall(texte)) + sum(len(COLONNES_INTERDITES & set(t.columns)) for t in tableaux)
    ok = not a.exception and not fuites
    echecs += not ok
    etat = f"{len(a.warning)} avertissement(s) « non disponible »" if a.warning else "données réelles"
    print(f"[{'OK' if ok else 'ÉCHEC'}] {page:<12} {etat} ; erreurs : {len(a.exception)} ; fuites PII : {fuites}")
    print("     " + " | ".join(f"{m.label} = {m.value}".replace("\u202f", " ") for m in a.metric))
sys.exit(1 if echecs else 0)

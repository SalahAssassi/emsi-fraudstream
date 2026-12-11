"""Crée (idempotent) la connexion, les datasets, les graphiques et le tableau de bord Superset de FraudStream.

Exécuté DANS le conteneur Superset :
  docker exec fraudstream-superset-1 python /app/setup_dashboards.py
La connexion à la base `analytics` utilise le rôle PostgreSQL en LECTURE SEULE `superset_lecture`.
Chaque graphique est enregistré avec son `query_context` puis rejoué via /api/v1/chart/<id>/data/ :
le script affiche le nombre de lignes renvoyées (preuve que le graphique fonctionne).
"""
import json
import os
import sys

import requests

BASE = "http://localhost:8088"
s = requests.Session()
tok = s.post(f"{BASE}/api/v1/security/login", json={
    "username": "admin", "password": os.environ["SUPERSET_ADMIN_PASSWORD"], "provider": "db", "refresh": True}).json()
s.headers["Authorization"] = f"Bearer {tok['access_token']}"
s.headers["X-CSRFToken"] = s.get(f"{BASE}/api/v1/security/csrf_token/").json()["result"]
s.headers["Referer"] = BASE


def find(kind, col, value):
    q = json.dumps({"filters": [{"col": col, "opr": "eq", "value": value}]})
    r = s.get(f"{BASE}/api/v1/{kind}/", params={"q": q}).json().get("result", [])
    return r[0]["id"] if r else None


def upsert(kind, col, value, payload):
    pk = find(kind, col, value)
    r = s.put(f"{BASE}/api/v1/{kind}/{pk}", json=payload) if pk else s.post(f"{BASE}/api/v1/{kind}/", json=payload)
    if r.status_code not in (200, 201):
        sys.exit(f"{kind} {value} : {r.status_code} {r.text[:400]}")
    return pk or r.json()["id"]


# ───────────── connexion (lecture seule) ─────────────
ro_pwd = os.getenv("PG_SUPERSET_RO_PASSWORD", "superset-lecture-dev-pwd")
db_id = upsert("database", "database_name", "FraudStream analytics", {
    "database_name": "FraudStream analytics",
    "sqlalchemy_uri": f"postgresql+psycopg2://superset_lecture:{ro_pwd}@postgres:5432/analytics",
    "expose_in_sqllab": True, "allow_dml": False})
print(f"[superset] base 'FraudStream analytics' id={db_id} (rôle superset_lecture)")

# ───────────── datasets ─────────────
ds = {}
for t in ["kpi_daily", "agg_categorie", "agg_etat", "agg_heatmap", "cube_fraude", "fraud_alerts", "ml_metrics",
          "quality_results"]:
    pk = find("dataset", "table_name", t)
    if not pk:
        r = s.post(f"{BASE}/api/v1/dataset/", json={"database": db_id, "schema": "public", "table_name": t})
        if r.status_code != 201:
            sys.exit(f"dataset {t} : {r.status_code} {r.text[:300]}")
        pk = r.json()["id"]
    s.put(f"{BASE}/api/v1/dataset/{pk}/refresh")
    ds[t] = pk
print(f"[superset] datasets : {ds}")

M = lambda sql, label: {"expressionType": "SQL", "sqlExpression": sql, "label": label}
AXIS = lambda col, grain=None: {"columnType": "BASE_AXIS", "expressionType": "SQL", "sqlExpression": col,
                                "label": col, **({"timeGrain": grain} if grain else {})}


def chart(name, viz, table, form, query):
    """form : paramètres d'affichage ; query : requête équivalente (pour /data et la preuve)."""
    params = {"datasource": f"{ds[table]}__table", "viz_type": viz, **form}
    qc = {"datasource": {"id": ds[table], "type": "table"}, "force": False, "form_data": params,
          "queries": [{"filters": [], "extras": {}, "row_limit": 10000, **query}],
          "result_format": "json", "result_type": "full"}
    return upsert("chart", "slice_name", name, {
        "slice_name": name, "viz_type": viz, "datasource_id": ds[table], "datasource_type": "table",
        "params": json.dumps(params), "query_context": json.dumps(qc)})


taux = M("100.0 * SUM(nb_fraudes) / NULLIF(SUM(nb_transactions), 0)", "Taux de fraude (%)")
charts = [
    chart("Alertes de fraude (total)", "big_number_total", "fraud_alerts",
          {"metric": M("COUNT(*)", "Alertes"), "subheader": "alertes publiées"},
          {"metrics": [M("COUNT(*)", "Alertes")]}),
    chart("Taux de fraude global", "big_number_total", "kpi_daily",
          {"metric": taux, "y_axis_format": ".3f"}, {"metrics": [taux]}),
    chart("Fraudes par semaine", "echarts_timeseries_line", "kpi_daily",
          {"x_axis": "date", "time_grain_sqla": "P1W", "metrics": [M("SUM(nb_fraudes)", "Fraudes")],
           "groupby": [], "row_limit": 10000},
          {"columns": [AXIS("date", "P1W")], "metrics": [M("SUM(nb_fraudes)", "Fraudes")],
           "orderby": [[AXIS("date", "P1W"), True]]}),
    chart("Taux de fraude par catégorie", "echarts_timeseries_bar", "agg_categorie",
          {"x_axis": "categorie", "metrics": [M("MAX(taux_fraude_pct)", "Taux (%)")], "groupby": [],
           "x_axis_sort": "Taux (%)", "x_axis_sort_asc": False, "row_limit": 100},
          {"columns": [AXIS("categorie")], "metrics": [M("MAX(taux_fraude_pct)", "Taux (%)")],
           "orderby": [[M("MAX(taux_fraude_pct)", "Taux (%)"), False]]}),
    chart("Heatmap jour × heure (taux de fraude)", "heatmap_v2", "agg_heatmap",
          {"x_axis": "heure", "groupby": "nom_jour", "metric": M("MAX(taux_fraude_pct)", "Taux (%)"),
           "linear_color_scheme": "oranges", "show_values": False, "normalize_across": "heatmap"},
          {"columns": ["heure", "nom_jour"], "metrics": [M("MAX(taux_fraude_pct)", "Taux (%)")]}),
    chart("Top 10 États (nombre de fraudes)", "echarts_timeseries_bar", "agg_etat",
          {"x_axis": "etat", "metrics": [M("SUM(nb_fraudes)", "Fraudes")], "groupby": [], "row_limit": 10,
           "x_axis_sort": "Fraudes", "x_axis_sort_asc": False},
          {"columns": [AXIS("etat")], "metrics": [M("SUM(nb_fraudes)", "Fraudes")],
           "orderby": [[M("SUM(nb_fraudes)", "Fraudes"), False]], "row_limit": 10}),
    chart("Alertes par motif", "pie", "fraud_alerts",
          {"groupby": ["motifs"], "metric": M("COUNT(*)", "Alertes"), "show_labels": True},
          {"columns": ["motifs"], "metrics": [M("COUNT(*)", "Alertes")]}),
    chart("Dernières alertes", "table", "fraud_alerts",
          {"query_mode": "raw", "all_columns": ["alerte_creee_le", "trans_ts", "cc_masked", "category", "amt",
                                                "score", "motifs", "statut_carte", "mode", "version_modele"],
           "order_by_cols": [json.dumps(["alerte_creee_le", False])], "row_limit": 200},
          {"columns": ["alerte_creee_le", "trans_ts", "cc_masked", "category", "amt", "score", "motifs",
                       "statut_carte", "mode", "version_modele"], "orderby": [["alerte_creee_le", False]],
           "row_limit": 200}),
    chart("Comparaison des modèles ML", "table", "ml_metrics",
          {"query_mode": "raw", "all_columns": ["modele", "val_auc_pr", "test_auc_pr", "test_auc_roc", "seuil",
                                                "test_precision", "test_rappel", "test_f1", "trained_at"],
           "row_limit": 100},
          {"columns": ["modele", "val_auc_pr", "test_auc_pr", "test_auc_roc", "seuil", "test_precision",
                       "test_rappel", "test_f1", "trained_at"], "orderby": [["trained_at", False]]}),
]
names = ["Alertes de fraude (total)", "Taux de fraude global", "Fraudes par semaine", "Taux de fraude par catégorie",
         "Heatmap jour × heure (taux de fraude)", "Top 10 États (nombre de fraudes)", "Alertes par motif",
         "Dernières alertes", "Comparaison des modèles ML"]

# ───────────── tableau de bord (grille 12 colonnes) ─────────────
layout = [[(0, 3), (1, 3), (6, 6)], [(2, 12)], [(3, 6), (5, 6)], [(4, 12)], [(7, 12)], [(8, 12)]]
pos = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
       "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
       "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": "FraudStream — Fraude"}}}
for i, row in enumerate(layout):
    rid = f"ROW-{i}"
    pos["GRID_ID"]["children"].append(rid)
    pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"}}
    for idx, width in row:
        cid = f"CHART-{charts[idx]}"
        pos[rid]["children"].append(cid)
        pos[cid] = {"type": "CHART", "id": cid, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                    "meta": {"chartId": charts[idx], "width": width, "height": 50, "sliceName": names[idx]}}
dash = upsert("dashboard", "dashboard_title", "FraudStream — Fraude", {
    "dashboard_title": "FraudStream — Fraude", "slug": "fraudstream-fraude", "published": True,
    "position_json": json.dumps(pos), "json_metadata": json.dumps({"refresh_frequency": 300})})
for c in charts:  # rattache chaque graphique au tableau de bord
    s.put(f"{BASE}/api/v1/chart/{c}", json={"dashboards": [dash]})
print(f"[superset] tableau de bord id={dash} : {BASE}/superset/dashboard/fraudstream-fraude/")

# ───────────── preuve : chaque graphique renvoie des données ─────────────
ok = True
for c, n in zip(charts, names):
    r = s.get(f"{BASE}/api/v1/chart/{c}/data/")
    try:
        res = r.json()["result"][0]
        print(f"[superset]   {n:<42} HTTP {r.status_code} : {res.get('rowcount')} ligne(s) ; ex. {json.dumps(res['data'][:1], default=str, ensure_ascii=False)[:150]}")
    except Exception:
        ok = False
        print(f"[superset]   {n:<42} HTTP {r.status_code} ERREUR {r.text[:300]}")
sys.exit(0 if ok else 1)

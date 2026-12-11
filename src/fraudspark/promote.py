"""Promotion (tâche Airflow séparée de l'entraînement) : relit dans MLflow les runs de la
DERNIÈRE session d'entraînement et applique la règle de promotion de train.promote_best.

Usage : spark-submit src/fraudspark/promote.py [--mode if-better|always]
"""
import argparse
import json
import os

import mlflow
from mlflow.tracking import MlflowClient

from fraudspark.train import EXPERIMENT, promote_best

ap = argparse.ArgumentParser()
ap.add_argument("--mode", choices=["if-better", "always"], default="if-better")
args = ap.parse_args()

mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
client = MlflowClient()
exp = client.get_experiment_by_name(EXPERIMENT)
runs = client.search_runs([exp.experiment_id], filter_string="tags.session != ''",
                          order_by=["attributes.start_time DESC"], max_results=50)
if not runs:
    raise SystemExit("Aucun run d'entraînement avec session : lancer train.py d'abord")
session = runs[0].data.tags["session"]
results = [{"modele": r.data.params["modele"], "run_id": r.info.run_id,
            "model_uri": f"runs:/{r.info.run_id}/model",
            "val_auc_pr": r.data.metrics["val_auc_pr"], "test_auc_pr": r.data.metrics["test_auc_pr"],
            "seuil": r.data.metrics["seuil"]} for r in runs if r.data.tags.get("session") == session]
print(f"[promotion] session {session} : " + ", ".join(
    f"{r['modele']} (val {r['val_auc_pr']:.4f} / test {r['test_auc_pr']:.4f})" for r in results))
print("[promotion] décision :", json.dumps(promote_best(results, args.mode)))

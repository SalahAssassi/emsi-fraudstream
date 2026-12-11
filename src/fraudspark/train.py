"""Entraînement et comparaison de 3 modèles Spark MLlib, suivi MLflow, promotion du meilleur.

Découpage TEMPOREL (jamais aléatoire : on prédit le futur à partir du passé) :
  - apprentissage : fraudTrain, avant le 80e percentile de la date  (train_fit)
  - validation    : fraudTrain, les 20 % les plus récents             (choix du modèle et du seuil)
  - test          : fraudTest (juin -> déc. 2020), jamais vu          (métriques finales)

Déséquilibre (0,58 % de fraudes) : weightCol = poids « équilibré » n / (2 * n_classe).
Métrique principale : AUC-PR (l'AUC-ROC est trop optimiste quand les positifs sont rares).

Usage : spark-submit --driver-memory 3g src/fraudspark/train.py [--models lr,rf,gbt]
"""
import argparse
import json
import os
import time

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from fraudspark.common import path, spark_session
from fraudspark.features import FEATURE_COLS_CAT, FEATURE_COLS_NUM, LABEL

MODEL_NAME = "fraudstream-detecteur-fraude"
EXPERIMENT = "fraudstream-fraude"
THRESHOLDS = [round(0.01 * i, 2) for i in range(5, 100)]      # 0.05 -> 0.99


def build_pipeline(kind):
    idx = StringIndexer(inputCols=FEATURE_COLS_CAT, outputCols=[c + "_idx" for c in FEATURE_COLS_CAT],
                        handleInvalid="keep")                    # catégorie inconnue -> indice dédié
    ohe = OneHotEncoder(inputCols=idx.getOutputCols(), outputCols=[c + "_ohe" for c in FEATURE_COLS_CAT])
    asm = VectorAssembler(inputCols=FEATURE_COLS_NUM + ohe.getOutputCols(), outputCol="features_raw",
                          handleInvalid="keep")
    common = dict(labelCol=LABEL, weightCol="poids")
    if kind == "lr":
        # la régression logistique a besoin de variables à la même échelle
        scaler = StandardScaler(inputCol="features_raw", outputCol="features")
        clf = LogisticRegression(featuresCol="features", maxIter=100, regParam=0.001, **common)
        return Pipeline(stages=[idx, ohe, asm, scaler, clf]), {"maxIter": 100, "regParam": 0.001}
    if kind == "rf":
        p = {"numTrees": 50, "maxDepth": 10, "subsamplingRate": 0.7, "seed": 42}
        return Pipeline(stages=[idx, ohe, asm, RandomForestClassifier(featuresCol="features_raw", **p, **common)]), p
    p = {"maxIter": 50, "maxDepth": 6, "stepSize": 0.1, "seed": 42}
    return Pipeline(stages=[idx, ohe, asm, GBTClassifier(featuresCol="features_raw", **p, **common)]), p


def with_p1(pred):
    return pred.withColumn("p1", vector_to_array("probability")[1])


def threshold_table(pred):
    """Précision / rappel / F1 pour chaque seuil, en UNE passe Spark."""
    aggs = []
    for i, th in enumerate(THRESHOLDS):
        pos = F.col("p1") >= th
        aggs += [F.sum((pos & (F.col(LABEL) == 1)).cast("int")).alias(f"tp{i}"),
                 F.sum((pos & (F.col(LABEL) == 0)).cast("int")).alias(f"fp{i}")]
    row = pred.agg(F.sum(LABEL).alias("p"), *aggs).first()
    out = []
    for i, th in enumerate(THRESHOLDS):
        tp, fp, p = row[f"tp{i}"], row[f"fp{i}"], row["p"]
        prec = tp / (tp + fp) if tp + fp else 0.0
        rec = tp / p if p else 0.0
        f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
        out.append({"seuil": th, "precision": prec, "rappel": rec, "f1": f1})
    return out


def confusion(pred, th):
    r = pred.agg(
        F.sum(((F.col("p1") >= th) & (F.col(LABEL) == 1)).cast("int")).alias("tp"),
        F.sum(((F.col("p1") >= th) & (F.col(LABEL) == 0)).cast("int")).alias("fp"),
        F.sum(((F.col("p1") < th) & (F.col(LABEL) == 1)).cast("int")).alias("fn"),
        F.sum(((F.col("p1") < th) & (F.col(LABEL) == 0)).cast("int")).alias("tn")).first()
    tp, fp, fn, tn = r["tp"], r["fp"], r["fn"], r["tn"]
    prec = tp / (tp + fp) if tp + fp else 0.0
    rec = tp / (tp + fn) if tp + fn else 0.0
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": prec, "rappel": rec,
            "f1": 2 * prec * rec / (prec + rec) if prec + rec else 0.0}


def promote_best(results, mode="if-better"):
    """Choisit le meilleur modèle sur la VALIDATION (AUC-PR) ; lui donne l'alias `production`
    seulement si son AUC-PR test dépasse celle du modèle en production (mode if-better)."""
    best = max(results, key=lambda r: r["val_auc_pr"])
    client = MlflowClient()
    try:
        current = client.get_model_version_by_alias(MODEL_NAME, "production")
        current_pr = float(client.get_run(current.run_id).data.metrics["test_auc_pr"])
    except Exception:
        current, current_pr = None, -1.0
    promote = mode == "always" or (mode == "if-better" and best["test_auc_pr"] > current_pr)
    decision = {"meilleur_modele": best["modele"], "run_id": best.get("run_id"),
                "val_auc_pr": best["val_auc_pr"], "test_auc_pr": best["test_auc_pr"],
                "version_production_actuelle": current.version if current else None,
                "auc_pr_production_actuelle": current_pr, "promu": promote}
    if promote:
        mv = mlflow.register_model(best["model_uri"], MODEL_NAME)
        client.set_model_version_tag(MODEL_NAME, mv.version, "seuil", str(best["seuil"]))
        client.set_model_version_tag(MODEL_NAME, mv.version, "modele", best["modele"])
        client.set_registered_model_alias(MODEL_NAME, "production", mv.version)
        decision["nouvelle_version_production"] = mv.version
    return decision


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--models", default="lr,rf,gbt")
    ap.add_argument("--promote", choices=["if-better", "always", "never"], default="if-better")
    args = ap.parse_args()

    spark = spark_session("fraudstream-train")
    feats = spark.read.format("delta").load(path("gold", "features_transactions"))
    train_all = feats.filter("source_file = 'fraudTrain'")
    test = feats.filter("source_file = 'fraudTest'")
    cutoff = train_all.select(F.percentile_approx(F.col("trans_ts").cast("long"), 0.8)).first()[0]
    fit = train_all.filter(F.col("trans_ts").cast("long") < cutoff)
    val = train_all.filter(F.col("trans_ts").cast("long") >= cutoff)

    n, n_pos = fit.count(), fit.agg(F.sum(LABEL)).first()[0]
    w_pos, w_neg = n / (2.0 * n_pos), n / (2.0 * (n - n_pos))
    fit = fit.withColumn("poids", F.when(F.col(LABEL) == 1, w_pos).otherwise(w_neg)).persist()
    val, test = val.persist(), test.persist()
    split_info = {"cutoff": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(cutoff)),
                  "train_fit": n, "train_fit_fraudes": int(n_pos), "validation": val.count(),
                  "validation_fraudes": int(val.agg(F.sum(LABEL)).first()[0]),
                  "test": test.count(), "test_fraudes": int(test.agg(F.sum(LABEL)).first()[0]),
                  "poids_fraude": round(w_pos, 3), "poids_normal": round(w_neg, 4)}
    print("[train] découpage :", json.dumps(split_info))

    ev_pr = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="probability", metricName="areaUnderPR")
    ev_roc = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="probability", metricName="areaUnderROC")

    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    mlflow.set_experiment(EXPERIMENT)
    session = time.strftime("%Y%m%d-%H%M%S")        # regroupe les 3 runs d'un même entraînement
    results = []
    for kind in args.models.split(","):
        pipe, params = build_pipeline(kind)
        t0 = time.time()
        model = pipe.fit(fit)
        dur = time.time() - t0
        pv, pt = with_p1(model.transform(val)), with_p1(model.transform(test))
        # seuil choisi sur la VALIDATION (maximise le F1) puis appliqué tel quel au test
        table = threshold_table(pv)
        best = max(table, key=lambda r: r["f1"])
        cm = confusion(pt, best["seuil"])
        res = {"modele": kind, "duree_entrainement_s": round(dur, 1),
               "val_auc_pr": ev_pr.evaluate(pv), "test_auc_pr": ev_pr.evaluate(pt),
               "test_auc_roc": ev_roc.evaluate(pt), "seuil": best["seuil"],
               "val_f1": best["f1"], **{f"test_{k}": v for k, v in cm.items()}}
        with mlflow.start_run(run_name=kind, tags={"session": session}) as run:
            mlflow.log_params({**params, "modele": kind, **{f"split_{k}": v for k, v in split_info.items()},
                               "features": ",".join(FEATURE_COLS_NUM + FEATURE_COLS_CAT)})
            mlflow.log_metrics({k: float(v) for k, v in res.items() if k != "modele"})
            mlflow.log_dict({"seuils_validation": table}, "seuils_validation.json")
            mlflow.log_dict(cm, "matrice_confusion_test.json")
            info = mlflow.spark.log_model(model, artifact_path="model", pip_requirements=["pyspark==4.0.0"])
            res["run_id"], res["model_uri"] = run.info.run_id, info.model_uri
        results.append(res)
        print(f"[train] {kind}: AUC-PR test={res['test_auc_pr']:.4f} ROC={res['test_auc_roc']:.4f} "
              f"seuil={res['seuil']} P={cm['precision']:.3f} R={cm['rappel']:.3f} F1={cm['f1']:.3f} "
              f"({dur:.0f} s)", flush=True)

    decision = promote_best(results, args.promote)
    print("[train] décision :", json.dumps(decision))

    # tableau des métriques -> Gold (lu par les tableaux de bord et le rapport)
    rows = [{**{k: (float(v) if isinstance(v, (int, float)) else v) for k, v in r.items()
                if k != "model_uri"}, "trained_at": time.strftime("%Y-%m-%d %H:%M:%S")} for r in results]
    spark.createDataFrame(rows).write.format("delta").mode("append").option("mergeSchema", "true") \
         .save(path("gold", "ml_metrics"))
    print("\n| Modèle | AUC-PR (test) | AUC-ROC (test) | Seuil | Précision | Rappel | F1 | TP | FP | FN | TN | Durée (s) |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for r in results:
        print(f"| {r['modele']} | {r['test_auc_pr']:.4f} | {r['test_auc_roc']:.4f} | {r['seuil']} | "
              f"{r['test_precision']:.3f} | {r['test_rappel']:.3f} | {r['test_f1']:.3f} | {r['test_tp']} | "
              f"{r['test_fp']} | {r['test_fn']} | {r['test_tn']} | {r['duree_entrainement_s']} |")


if __name__ == "__main__":
    main()

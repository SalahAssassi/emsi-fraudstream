"""Contrôle qualité à l'entrée de Silver : Great Expectations + règles de quarantaine.

Les règles sont définies UNE SEULE FOIS (liste RULES) et servent à deux choses :
  1. construire la suite Great Expectations (rapport de qualité par micro-batch) ;
  2. construire les prédicats Spark qui envoient une ligne en quarantaine
     (silver/transactions_rejected) avec la liste des règles violées.
"""
import json
import os
from datetime import datetime, timezone

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import functions as F

# Montant maximal accepté. Paramétrable pour démontrer le rejeu Kappa : on rejoue tout
# l'historique avec une NOUVELLE règle (ex. QUALITY_AMT_MAX=5000) dans des tables _v2.
AMT_MAX = float(os.getenv("QUALITY_AMT_MAX", "50000"))

CATEGORIES = ["entertainment", "food_dining", "gas_transport", "grocery_net", "grocery_pos",
              "health_fitness", "home", "kids_pets", "misc_net", "misc_pos", "personal_care",
              "shopping_net", "shopping_pos", "travel"]

# (code de rejet, expectation GE, condition SQL Spark "la ligne est valide")
RULES = [
    ("trans_num_invalide",
     gxe.ExpectColumnValuesToMatchRegex(column="trans_num", regex=r"^[0-9a-f]{32}$"),
     "trans_num RLIKE '^[0-9a-f]{32}$'"),
    ("trans_num_absent",
     gxe.ExpectColumnValuesToNotBeNull(column="trans_num"),
     "trans_num IS NOT NULL"),
    ("cc_num_invalide",
     gxe.ExpectColumnValuesToMatchRegex(column="cc_num", regex=r"^[0-9]{11,19}$"),
     "cc_num RLIKE '^[0-9]{11,19}$'"),
    ("date_invalide",
     gxe.ExpectColumnValuesToNotBeNull(column="trans_ts"),
     "trans_ts IS NOT NULL"),
    ("montant_absent",
     gxe.ExpectColumnValuesToNotBeNull(column="amt"),
     "amt IS NOT NULL"),
    ("montant_hors_bornes",
     gxe.ExpectColumnValuesToBeBetween(column="amt", min_value=0.01, max_value=AMT_MAX),
     f"amt BETWEEN 0.01 AND {AMT_MAX}"),
    ("categorie_inconnue",
     gxe.ExpectColumnValuesToBeInSet(column="category", value_set=CATEGORIES),
     "category IN (" + ", ".join(f"'{c}'" for c in CATEGORIES) + ")"),
    ("latitude_invalide",
     gxe.ExpectColumnValuesToBeBetween(column="lat", min_value=-90, max_value=90),
     "lat BETWEEN -90 AND 90"),
    ("longitude_invalide",
     gxe.ExpectColumnValuesToBeBetween(column="long", min_value=-180, max_value=180),
     "long BETWEEN -180 AND 180"),
    ("lat_commercant_invalide",
     gxe.ExpectColumnValuesToBeBetween(column="merch_lat", min_value=-90, max_value=90),
     "merch_lat BETWEEN -90 AND 90"),
    ("long_commercant_invalide",
     gxe.ExpectColumnValuesToBeBetween(column="merch_long", min_value=-180, max_value=180),
     "merch_long BETWEEN -180 AND 180"),
    ("label_invalide",
     gxe.ExpectColumnValuesToBeInSet(column="is_fraud", value_set=[0, 1]),
     "is_fraud IN (0, 1)"),
    ("genre_invalide",
     gxe.ExpectColumnValuesToBeInSet(column="gender", value_set=["M", "F"]),
     "gender IN ('M', 'F')"),
]


def add_rejection_reasons(df):
    """Ajoute `rejection_reasons` : tableau des codes de règles violées (vide si valide).
    coalesce(..., False) : une valeur NULL fait échouer la règle (sauf règle dédiée)."""
    reasons = [F.when(~F.coalesce(F.expr(cond), F.lit(False)), F.lit(code)) for code, _, cond in RULES]
    return df.withColumn("rejection_reasons", F.filter(F.array(*reasons), lambda x: x.isNotNull()))


class GEValidator:
    """Contexte Great Expectations éphémère, créé une fois et réutilisé à chaque micro-batch."""

    def __init__(self, suite_name="silver_transactions"):
        self.ctx = gx.get_context(mode="ephemeral")
        ds = self.ctx.data_sources.add_spark(name="spark")
        asset = ds.add_dataframe_asset(name="silver_input")
        self.batch_def = asset.add_batch_definition_whole_dataframe("micro_batch")
        suite = gx.ExpectationSuite(name=suite_name)
        for _, expectation, _ in RULES:
            suite.add_expectation(expectation)
        self.suite = self.ctx.suites.add(suite)

    def validate(self, df, batch_id):
        """Retourne (succès global, liste de dicts résumant chaque expectation)."""
        batch = self.batch_def.get_batch(batch_parameters={"dataframe": df})
        res = batch.validate(self.suite)
        now = datetime.now(timezone.utc)
        rows = []
        for r in res.results:
            cfg = r.expectation_config
            rows.append({
                "batch_id": int(batch_id),
                "validated_at": now,
                "suite": self.suite.name,
                "expectation": cfg.type,
                "column": cfg.kwargs.get("column"),
                "success": bool(r.success),
                "element_count": int(r.result.get("element_count") or 0),
                "unexpected_count": int(r.result.get("unexpected_count") or 0),
                "unexpected_percent": float(r.result.get("unexpected_percent") or 0.0),
                "details": json.dumps(r.result.get("partial_unexpected_list", [])[:5], default=str),
            })
        return bool(res.success), rows

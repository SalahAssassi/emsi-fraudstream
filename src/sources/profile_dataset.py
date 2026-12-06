"""Profil rapide du dataset Kaggle (clients, cartes, commerçants, taux de fraude)."""
import pandas as pd
from common import CLIENT_COLUMNS, RAW_DIR

cols = ["cc_num", "merchant", "category", "is_fraud", "trans_date_trans_time", "amt"] + CLIENT_COLUMNS
for name in ("fraudTrain.csv", "fraudTest.csv", None):
    if name:
        df = pd.read_csv(RAW_DIR / name, usecols=cols, dtype={"cc_num": str, "zip": str})
        frames = locals().setdefault("frames", []); frames.append(df)
    else:
        df, name = pd.concat(frames), "TOTAL"
    print(f"== {name}")
    print(f"  lignes              : {len(df):,}")
    print(f"  fraudes             : {int(df.is_fraud.sum()):,} ({df.is_fraud.mean():.3%})")
    print(f"  période             : {df.trans_date_trans_time.min()} -> {df.trans_date_trans_time.max()}")
    print(f"  cartes (cc_num)     : {df.cc_num.nunique()}")
    print(f"  personnes uniques   : {len(df[CLIENT_COLUMNS].drop_duplicates())}")
    print(f"  commerçants         : {df.merchant.nunique()}  catégories : {df.category.nunique()}")
    print(f"  montant moyen/médian: {df.amt.mean():.2f} / {df.amt.median():.2f}  max {df.amt.max():.2f}")
print("Cartes rattachées à plusieurs personnes :",
      int((df.groupby("cc_num")[CLIENT_COLUMNS].nunique().max(axis=1) > 1).sum()))
print("Commerçants avec plusieurs catégories   :",
      int((df.groupby("merchant").category.nunique() > 1).sum()))
print("Longueur de cc_num (min/max)            :", df.cc_num.str.len().min(), df.cc_num.str.len().max())

"""Construit et VÉRIFIE le catalogue de données à partir de governance/catalogue/catalogue.yaml.

Contrôles (code de sortie 1 si l'un échoue) :
  1. chaque colonne réelle de chaque table Delta est documentée (et inversement) ;
  2. aucune colonne étiquetée PII.direct n'existe en dehors de Bronze (minimisation) ;
  3. chaque source de lignage existe (table du catalogue ou source externe).
Produit governance/catalogue/catalogue.md : fiches des tables (propriétaire, niveau, volumétrie,
dernière version Delta, colonnes + étiquettes) et graphe de lignage Mermaid.
Usage : spark-submit src/fraudspark/build_catalogue.py [catalogue_de_test.yaml]
"""
import sys
from collections import Counter

import yaml
from delta.tables import DeltaTable

from fraudspark.common import path, spark_session, table_exists

GOV = "/opt/fraudstream/governance/catalogue"
SRC = sys.argv[1] if len(sys.argv) > 1 else f"{GOV}/catalogue.yaml"   # autre fichier = test négatif
cat = yaml.safe_load(open(SRC, encoding="utf-8"))
spark = spark_session("fraudstream-catalogue")


def parse(spec):
    spec = spec or ""
    tags, _, desc = spec.partition("|")
    return [t for t in tags.split() if t], desc.strip()


erreurs, fiches, tags_total = [], [], Counter()
connus = set(cat["tables"]) | set(cat.get("sources_externes", {}))
for name, t in cat["tables"].items():
    layer, table = name.split(".", 1)
    p = path(layer, table)
    for src in t.get("sources", []):
        if src not in connus:
            erreurs.append(f"{name} : source de lignage inconnue « {src} »")
    if not table_exists(spark, p):
        erreurs.append(f"{name} : table Delta absente ({p})")
        continue
    df = spark.read.format("delta").load(p)
    reelles = [f.name for f in df.schema.fields]
    types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    doc = t.get("colonnes", {})
    for c in reelles:
        if c not in doc:
            erreurs.append(f"{name}.{c} : colonne non documentée")
    for c in doc:
        if c not in reelles:
            erreurs.append(f"{name}.{c} : documentée mais absente de la table")
    for c, spec in doc.items():
        tags, _ = parse(spec)
        tags_total.update(tags)
        if "PII.direct" in tags and layer != "bronze":
            erreurs.append(f"{name}.{c} : PII.direct hors Bronze (minimisation non respectée)")
    h = DeltaTable.forPath(spark, p).history(1).select("version", "timestamp", "operation").first()
    fiches.append((name, t, df.count(), h, reelles, types, doc))

# ───────────── rendu Markdown ─────────────
L = ["# Catalogue de données FraudStream", "",
     "> Généré par `src/fraudspark/build_catalogue.py` à partir de `catalogue.yaml`, **vérifié contre les schémas Delta réels**. Ne pas modifier à la main.", "",
     f"- Tables cataloguées : **{len(fiches)}** ; colonnes documentées : **{sum(len(f[4]) for f in fiches)}**",
     "- Étiquettes : " + ", ".join(f"`{k}` × {v}" for k, v in sorted(tags_total.items())),
     f"- Contrôles : **{'OK' if not erreurs else str(len(erreurs)) + ' écart(s)'}**", "",
     "## Lignage", "", "```mermaid", "flowchart LR"]
ident = lambda n: n.replace(".", "_")
for name, t in cat.get("sources_externes", {}).items():
    L.append(f'  {ident(name)}[("{name}")]')
for name, t in cat["tables"].items():
    for src in t.get("sources", []):
        L.append(f"  {ident(src)} --> {ident(name)}")
for dst, srcs in cat.get("restitution", {}).items():
    for src in srcs:
        L.append(f"  {ident(src)} -.-> {ident(dst)}")
L += ["```", "", "## Tables", "",
      "| Table | Niveau | Propriétaire | Lignes | Dernière version Delta | Job |", "|---|---|---|---|---|---|"]
for name, t, n, h, *_ in fiches:
    L.append(f"| `{name}` | {t['niveau']} | {cat['proprietaires'][t['proprietaire']]} | {n:,} | "
             f"v{h['version']} ({h['operation']}, {h['timestamp']:%d/%m/%Y %H:%M}) | `{t['job']}` |")
for name, t, n, h, reelles, types, doc in fiches:
    L += ["", f"### `{name}` — {t['niveau']}", "", t["description"], "",
          f"Sources : {', '.join('`' + s + '`' for s in t.get('sources', [])) or '—'}", "",
          "| Colonne | Type | Étiquettes | Description |", "|---|---|---|---|"]
    for c in reelles:
        tags, desc = parse(doc.get(c))
        L.append(f"| `{c}` | {types[c]} | {' '.join('`' + x + '`' for x in tags)} | {desc} |")
if erreurs:
    L += ["", "## Écarts détectés", ""] + [f"- {e}" for e in erreurs]
if len(sys.argv) == 1:
    open(f"{GOV}/catalogue.md", "w", encoding="utf-8").write("\n".join(L) + "\n")

print(f"[catalogue] {len(fiches)} tables, {sum(len(f[4]) for f in fiches)} colonnes, étiquettes : {dict(tags_total)}")
for e in erreurs:
    print(f"[catalogue] ÉCART : {e}")
print(f"[catalogue] {'OK' if not erreurs else 'ÉCHEC'} -> {GOV}/catalogue.md")
sys.exit(1 if erreurs else 0)

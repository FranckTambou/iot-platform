"""Empreinte des consolidations de quelques journées : documents MongoDB et fichiers Parquet.

Lancé dans le conteneur Airflow par scripts/demo_backfill.sh :
    python - 2026-11-29 2026-12-01 < scripts/empreinte_consolidations.py
"""

import glob
import hashlib
import json
import os
import sys

import pandas as pd
from pymongo import MongoClient

d1, d3 = sys.argv[1], sys.argv[2]
db = MongoClient(os.environ["MONGO_URL"]).get_default_database()
docs = list(db.consolidations_quotidiennes.find({"date": {"$gte": d1, "$lte": d3}}).sort("_id", 1))
texte = json.dumps(docs, sort_keys=True, default=str).encode()
print(f"   consolidations_quotidiennes : {len(docs)} documents, empreinte md5 {hashlib.md5(texte).hexdigest()}")
for jour in sorted({d["date"] for d in docs}):
    fichiers = sorted(glob.glob(f"{os.environ['DATA_LAKE_DIR']}/consolidations/date={jour}/*.parquet"))
    contenu = pd.concat([pd.read_parquet(f) for f in fichiers]) if fichiers else pd.DataFrame()
    noms = ", ".join(os.path.basename(f) for f in fichiers)
    print(f"   {jour} : {len(fichiers)} fichier parquet ({noms}), "
          f"empreinte md5 du contenu {hashlib.md5(contenu.to_csv(index=False).encode()).hexdigest()}")

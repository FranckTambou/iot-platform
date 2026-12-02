"""Remplit la collection mesures pour des journées passées, pour pouvoir montrer le backfill.

La plateforme ne tourne que depuis peu : sans historique, un backfill sur J-3..J-1 n'aurait
rien à consolider. Les mesures générées ont le même format et le même _id que celles du job
Spark (capteur|type|event_time en ms), une toutes les PAS secondes par couple, et un champ
source = "historique" pour les reconnaître. Relancer le script ne crée aucun doublon (upsert).

    python /opt/airflow/scripts/seed_historique.py --jours 3
    python /opt/airflow/scripts/seed_historique.py --jour 2026-11-20 --volume-faible   # une journée vide avant, pour montrer un échec
"""

import argparse
import math
import os
import random
from datetime import date, datetime, timedelta, timezone

from pymongo import MongoClient, UpdateOne

MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
TYPES = {"temperature": (18.0, 26.0, 0.6), "humidite": (35.0, 65.0, 1.5), "vibration": (40.0, 60.0, 2.5)}
CAPTEURS = [f"capteur-{i}" for i in range(1, 11)]


def mesures_du_jour(jour, pas_s, graine):
    tirage = random.Random(f"{graine}-{jour}")
    debut = datetime(jour.year, jour.month, jour.day, tzinfo=timezone.utc)
    for capteur in CAPTEURS:
        for type_mesure, (bas, haut, amplitude) in TYPES.items():
            base = tirage.uniform(bas, haut)
            for s in range(0, 86400, pas_s):
                t = debut + timedelta(seconds=s)
                valeur = base + amplitude * math.sin(2 * math.pi * s / 600) + tirage.uniform(-0.2, 0.2) * amplitude
                ms = int(t.timestamp() * 1000)
                yield {
                    "_id": f"{capteur}|{type_mesure}|{ms}",
                    "capteur_id": capteur,
                    "type": type_mesure,
                    "valeur": round(valeur, 3),
                    "event_time": t,
                    "arrivee_kafka": t,
                    "source": "historique",
                }


def inserer(db, docs):
    paquet, total = [], 0
    for doc in docs:
        paquet.append(UpdateOne({"_id": doc["_id"]}, {"$setOnInsert": doc}, upsert=True))
        if len(paquet) == 5000:
            total += db.mesures.bulk_write(paquet, ordered=False).upserted_count
            paquet = []
    if paquet:
        total += db.mesures.bulk_write(paquet, ordered=False).upserted_count
    return total


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--jours", type=int, default=3, help="nombre de journées avant aujourd'hui (défaut : 3)")
    p.add_argument("--jour", help="une seule journée, AAAA-MM-JJ")
    p.add_argument("--pas", type=int, default=60, help="secondes entre deux mesures d'un couple (défaut : 60)")
    p.add_argument("--volume-faible", action="store_true",
                   help="seulement 900 mesures dans la journée (une par couple toutes les 48 min), pour faire échouer quality_check")
    args = p.parse_args()

    aujourd_hui = datetime.now(timezone.utc).date()
    jours = [date.fromisoformat(args.jour)] if args.jour else \
        [aujourd_hui - timedelta(days=k) for k in range(args.jours, 0, -1)]

    db = MongoClient(MONGO_URL, serverSelectionTimeoutMS=10000).get_default_database()
    for jour in jours:
        docs = mesures_du_jour(jour, 2880 if args.volume_faible else args.pas, graine=42)
        ajoutees = inserer(db, docs)
        debut = datetime(jour.year, jour.month, jour.day, tzinfo=timezone.utc)
        total = db.mesures.count_documents({"event_time": {"$gte": debut, "$lt": debut + timedelta(days=1)}})
        print(f"{jour} : {ajoutees} mesures ajoutées, {total} au total pour la journée")


if __name__ == "__main__":
    main()

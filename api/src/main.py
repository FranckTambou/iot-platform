"""API REST de consultation : capteurs, agrégats, alertes et consolidations.

Lecture seule. Docs interactives sur http://localhost:3001/docs
"""

import os
import re
from datetime import datetime
from typing import Literal, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import RedirectResponse
from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import PyMongoError

MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
TYPES = ("temperature", "humidite", "vibration")

client = MongoClient(MONGO_URL, serverSelectionTimeoutMS=3000, tz_aware=True)
db = client.get_default_database()

app = FastAPI(title="API IoT", description="Consultation des agrégats, alertes et consolidations", version="1.0")


def numero(capteur_id):
    """capteur-2 avant capteur-10, et les capteurs de test (cas limites injectés) à la fin."""
    trouve = re.search(r"^capteur-(\d+)$", capteur_id)
    return (0, int(trouve.group(1)), "") if trouve else (1, 0, capteur_id)


def page_de(curseur, page, taille):
    return list(curseur.skip((page - 1) * taille).limit(taille))


@app.get("/", include_in_schema=False)
def accueil():
    """La racine renvoie vers la documentation interactive."""
    return RedirectResponse(url="docs")


@app.get("/health")
def sante():
    try:
        client.admin.command("ping")
    except PyMongoError as erreur:
        raise HTTPException(status_code=503, detail=f"MongoDB injoignable : {erreur}")
    return {"statut": "ok"}


@app.get("/api/capteurs")
def capteurs():
    """Capteurs connus, avec leur dernière mesure pour chaque type.

    Une requête find_one par couple, triée sur event_time décroissant : chacune lit une seule
    entrée de l'index (capteur_id, type, event_time)."""
    resultat = []
    for capteur_id in sorted(db.mesures.distinct("capteur_id"), key=numero):
        dernieres = {}
        for type_mesure in TYPES:
            m = db.mesures.find_one({"capteur_id": capteur_id, "type": type_mesure},
                                    {"_id": 0, "valeur": 1, "event_time": 1},
                                    sort=[("event_time", DESCENDING)])
            if m:
                dernieres[type_mesure] = m
        resultat.append({"capteur_id": capteur_id, "derniere_mesure": dernieres})
    return {"nb_capteurs": len(resultat), "capteurs": resultat}


@app.get("/api/capteurs/{capteur_id}/agregats")
def agregats(
    capteur_id: str,
    type: Optional[Literal["temperature", "humidite", "vibration"]] = None,
    debut: Optional[datetime] = Query(None, description="fenetre_debut >= debut (ISO 8601)"),
    fin: Optional[datetime] = Query(None, description="fenetre_debut < fin (ISO 8601)"),
    page: int = Query(1, ge=1),
    taille: int = Query(50, ge=1, le=500),
):
    """Fenêtres d'un capteur, des plus récentes aux plus anciennes.

    Avec un type, la requête suit l'index (capteur_id, type, fenetre_debut -1) : égalité sur les
    deux premiers champs, puis l'ordre de l'index sert directement de tri."""
    filtre = {"capteur_id": capteur_id}
    if type:
        filtre["type"] = type
    if debut or fin:
        filtre["fenetre_debut"] = {}
        if debut:
            filtre["fenetre_debut"]["$gte"] = debut
        if fin:
            filtre["fenetre_debut"]["$lt"] = fin
    total = db.agregats.count_documents(filtre)
    if total == 0 and not db.agregats.find_one({"capteur_id": capteur_id}, {"_id": 1}):
        raise HTTPException(status_code=404, detail=f"aucun agrégat pour le capteur {capteur_id}")
    # avec un type, on trie seulement sur fenetre_debut pour que l'ordre de l'index serve de tri
    tri = [("fenetre_debut", DESCENDING)] if type else [("fenetre_debut", DESCENDING), ("type", ASCENDING)]
    docs = page_de(db.agregats.find(filtre, {"_id": 0}).sort(tri), page, taille)
    return {"capteur_id": capteur_id, "type": type, "page": page, "taille": taille, "total": total, "agregats": docs}


@app.get("/api/alertes")
def alertes(
    statut: Optional[Literal["active", "resolue"]] = None,
    capteur_id: Optional[str] = None,
    page: int = Query(1, ge=1),
    taille: int = Query(50, ge=1, le=500),
):
    """Alertes, de la plus récente à la plus ancienne (date de la valeur en cause)."""
    filtre = {}
    if statut:
        filtre["statut"] = statut
    if capteur_id:
        filtre["capteur_id"] = capteur_id
    total = db.alertes.count_documents(filtre)
    docs = page_de(db.alertes.find(filtre).sort("event_time", DESCENDING), page, taille)
    return {"statut": statut, "page": page, "taille": taille, "total": total, "alertes": docs}


@app.get("/api/consolidations")
def consolidations(
    date: Optional[str] = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$", description="AAAA-MM-JJ"),
    capteur_id: Optional[str] = None,
    type: Optional[Literal["temperature", "humidite", "vibration"]] = None,
    page: int = Query(1, ge=1),
    taille: int = Query(100, ge=1, le=500),
):
    """Consolidations quotidiennes produites par le DAG Airflow, journée la plus récente d'abord."""
    filtre = {}
    if date:
        filtre["date"] = date
    if capteur_id:
        filtre["capteur_id"] = capteur_id
    if type:
        filtre["type"] = type
    total = db.consolidations_quotidiennes.count_documents(filtre)
    tri = [("date", DESCENDING), ("capteur_id", ASCENDING), ("type", ASCENDING)]
    docs = page_de(db.consolidations_quotidiennes.find(filtre, {"_id": 0}).sort(tri), page, taille)
    return {"page": page, "taille": taille, "total": total, "consolidations": docs}

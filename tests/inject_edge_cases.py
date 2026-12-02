"""Injecte des cas limites dans iot.mesures, puis vérifie dans MongoDB ce que le pipeline en a fait.

    docker compose run --rm service-injecteur | tee tests/trace_inject_edge_cases.log
    (ou scripts/demo_cas_limites.sh, qui fait la même chose)

Les cas en retard, désordonnés et en double utilisent des capteurs de test (capteur-test-...),
que le producteur n'envoie jamais : leurs fenêtres ne contiennent que les messages injectés, on
peut donc dire exactement combien de mesures chaque fenêtre doit compter.

| cas                   | ce qui est envoyé                                   | ce qu'on attend                                  |
|-----------------------|-----------------------------------------------------|--------------------------------------------------|
| retard                | 6 mesures en retard de 5 à 45 s                     | intégrées à leurs fenêtres (watermark d'1 min)   |
| hors watermark        | 3 mesures en retard de 90 à 150 s                   | gardées dans mesures, absentes des agrégats      |
| désordre              | 5 mesures d'un capteur, event_time non monotone     | toutes intégrées, l'ordre d'arrivée ne compte pas|
| doublons              | 3 mesures envoyées 2 fois chacune                   | comptées une seule fois                          |
| malformés             | JSON invalide, champ manquant, valeur non numérique,| en dlq avec la raison, le job continue           |
|                       | event_time manquant, type inconnu                   |                                                  |
| anomalie              | un pic sur capteur-5 / temperature                  | une alerte active                                |
"""

import json
import os
import sys
import time
from datetime import datetime, timezone

ICI = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, "/app/src")  # dans le conteneur service-injecteur
sys.path.insert(0, os.path.join(ICI, "..", "producer", "src"))  # depuis le dépôt

from confluent_kafka import Producer  # noqa: E402
from pymongo import MongoClient  # noqa: E402

from capteurs import REGLAGES, Simulateur  # noqa: E402

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "service-kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")
MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
GRAINE = int(os.getenv("SIMULATION_GRAINE", "42"))
ATTENTE_S = int(os.getenv("VERIFICATION_ATTENTE_S", "30"))
PAS_MS, FENETRE_MS = 10_000, 30_000

envois = []  # un élément par message envoyé : cas, capteur, type, event_ms, attendu, partition, offset


def heure(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def envoyer(producteur, cas, cle, corps, attendu, capteur=None, type_mesure=None, event_ms=None):
    envoi = {"cas": cas, "capteur": capteur, "type": type_mesure, "event_ms": event_ms,
             "attendu": attendu, "corps": corps, "partition": None, "offset": None}

    def livre(erreur, message):
        if erreur is None:
            envoi["partition"], envoi["offset"] = message.partition(), message.offset()
        else:
            envoi["erreur"] = str(erreur)

    valeur = corps if isinstance(corps, bytes) else json.dumps(corps).encode()
    producteur.produce(TOPIC, key=cle.encode(), value=valeur, on_delivery=livre)
    envois.append(envoi)


def mesure(capteur, type_mesure, valeur, event_ms):
    return {"capteur_id": capteur, "type": type_mesure, "valeur": valeur, "event_time": event_ms}


def injecter(producteur, maintenant):
    # 1. retard de 5 à 45 s : sous le watermark d'une minute
    for i, retard in enumerate((5, 12, 20, 28, 37, 45)):
        t = maintenant - retard * 1000
        envoyer(producteur, "retard", "capteur-test-retard", mesure("capteur-test-retard", "temperature", 20.0 + i, t),
                f"intégré (retard {retard} s < 1 min)", "capteur-test-retard", "temperature", t)

    # 2. au-delà du watermark
    for i, retard in enumerate((90, 120, 150)):
        t = maintenant - retard * 1000
        envoyer(producteur, "hors_watermark", "capteur-test-hors-watermark",
                mesure("capteur-test-hors-watermark", "temperature", 30.0 + i, t),
                f"écarté des agrégats (retard {retard} s > 1 min), gardé dans mesures",
                "capteur-test-hors-watermark", "temperature", t)

    # 3. désordre : event_time non monotone pour un même capteur
    for i, decalage in enumerate((2, 9, 4, 7, 1)):
        t = maintenant - decalage * 1000
        envoyer(producteur, "desordre", "capteur-test-desordre", mesure("capteur-test-desordre", "humidite", 50.0 + i, t),
                "intégré malgré l'ordre d'arrivée", "capteur-test-desordre", "humidite", t)

    # 4. doublons stricts : le même message (mêmes octets) publié deux fois
    for i, decalage in enumerate((3, 2, 1)):
        t = maintenant - decalage * 1000
        corps = json.dumps(mesure("capteur-test-doublon", "vibration", 45.0 + i, t)).encode()
        for copie in (1, 2):
            envoyer(producteur, "doublon", "capteur-test-doublon", corps,
                    f"copie {copie}/2, compté une seule fois", "capteur-test-doublon", "vibration", t)

    # 5. messages malformés
    malformes = [
        (b'{"capteur_id": "capteur-1", "type": "temperature", "valeur": 21.5, "event_time": ', "json_invalide"),
        (json.dumps({"capteur_id": "capteur-1", "type": "temperature", "event_time": maintenant}).encode(),
         "champ_manquant:valeur"),
        (json.dumps({"capteur_id": "capteur-1", "type": "temperature", "valeur": "abc", "event_time": maintenant}).encode(),
         "valeur_non_numerique"),
        (json.dumps({"capteur_id": "capteur-1", "type": "temperature", "valeur": 21.5}).encode(),
         "champ_manquant:event_time"),
        (json.dumps({"capteur_id": "capteur-1", "type": "pression", "valeur": 1013.0, "event_time": maintenant}).encode(),
         "type_inconnu"),
    ]
    for corps, raison in malformes:
        envoyer(producteur, "malforme", "capteur-1", corps, f"dlq, raison {raison}")
        envois[-1]["raison"] = raison

    # 6. une anomalie sur un vrai capteur : niveau normal + 8 °C
    simulateur = Simulateur(GRAINE)
    valeur = round(simulateur.niveau("capteur-5", "temperature", maintenant / 1000) + 8.0, 3)
    envoyer(producteur, "anomalie", "capteur-5", mesure("capteur-5", "temperature", valeur, maintenant),
            "alerte active (|v - moyenne| > 2 écarts-types)", "capteur-5", "temperature", maintenant)


def fenetres_de(event_ms):
    """Débuts (ms) des 3 fenêtres de 30 s, pas de 10 s, qui contiennent event_ms."""
    f = (event_ms // PAS_MS) * PAS_MS
    return [f - 20_000, f - 10_000, f]


def cle_fenetre(capteur, type_mesure, debut_ms):
    return f"{capteur}|{type_mesure}|{datetime.fromtimestamp(debut_ms / 1000, tz=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}"


def verifier(db):
    resultats = []

    def noter(ok, texte):
        resultats.append(ok)
        print(f"  [{'OK' if ok else 'KO'}] {texte}")

    # fenêtres attendues pour les cas intégrés : nombre de mesures distinctes injectées dans chaque fenêtre
    for cas in ("retard", "desordre", "doublon"):
        print(f"\n-- {cas}")
        evts = [e for e in envois if e["cas"] == cas]
        capteur, type_mesure = evts[0]["capteur"], evts[0]["type"]
        distincts = sorted({e["event_ms"] for e in evts})
        n_mesures = db.mesures.count_documents({"capteur_id": capteur, "_id": {"$in": [
            f"{capteur}|{type_mesure}|{t}" for t in distincts]}})
        noter(n_mesures == len(distincts),
              f"mesures : {n_mesures} document(s) pour {len(evts)} message(s) envoyé(s), {len(distincts)} attendu(s)")
        for debut in sorted({d for t in distincts for d in fenetres_de(t)}):
            attendu = sum(1 for t in distincts if debut <= t < debut + FENETRE_MS)
            doc = db.agregats.find_one({"_id": cle_fenetre(capteur, type_mesure, debut)})
            trouve = doc["nb_mesures"] if doc else 0
            moyenne = f", moyenne {doc['moyenne']:.2f}" if doc else ""
            noter(trouve == attendu, f"fenêtre {heure(debut)}-{heure(debut + FENETRE_MS)} : "
                                     f"{trouve} mesure(s), {attendu} attendue(s){moyenne}")

    print("\n-- hors_watermark")
    for e in (x for x in envois if x["cas"] == "hors_watermark"):
        gardee = db.mesures.find_one({"_id": f"{e['capteur']}|{e['type']}|{e['event_ms']}"}) is not None
        fenetres = db.agregats.count_documents({"_id": {"$in": [cle_fenetre(e["capteur"], e["type"], d)
                                                               for d in fenetres_de(e["event_ms"])]}})
        noter(gardee and fenetres == 0,
              f"event_time {heure(e['event_ms'])} : dans mesures = {gardee}, fenêtres d'agrégat = {fenetres} (0 attendu)")

    print("\n-- malforme")
    for e in (x for x in envois if x["cas"] == "malforme"):
        doc = db.dlq.find_one({"_id": f"{TOPIC}-{e['partition']}-{e['offset']}"})
        raison = doc["raison"] if doc else None
        noter(raison == e["raison"], f"partition {e['partition']} offset {e['offset']} : dlq raison = {raison} "
                                     f"(attendu {e['raison']})")

    print("\n-- anomalie")
    e = next(x for x in envois if x["cas"] == "anomalie")
    alerte = db.alertes.find_one({"_id": f"{e['capteur']}|{e['type']}|{e['event_ms']}"})
    if alerte:
        ref = alerte["reference"]
        noter(True, f"alerte {alerte['statut']} : valeur {alerte['valeur']}, référence moyenne {ref['moyenne']:.2f}, "
                    f"écart-type {ref['ecart_type']:.3f} sur {ref['nb_mesures']} mesures, "
                    f"écart {alerte['ecart']:.2f} > seuil {alerte['seuil']:.2f}")
    else:
        noter(False, "aucune alerte trouvée pour le pic injecté")
    return resultats


def main():
    producteur = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "partitioner": "murmur2_random"})
    maintenant = time.time_ns() // 1_000_000
    print(f"Injection de cas limites dans {TOPIC} à {heure(maintenant)} UTC "
          f"(seuil pic temperature : {REGLAGES['temperature']['pic']} pour les anomalies du producteur)\n")
    injecter(producteur, maintenant)
    restants = producteur.flush(30)
    if restants:
        print(f"ERREUR : {restants} message(s) non livré(s)")
        sys.exit(2)

    print(f"{'cas':<15} {'clé / capteur':<28} {'event_time':<13} {'retard':>7} {'part.':>5} {'offset':>8}  attendu")
    for e in envois:
        retard = f"{(maintenant - e['event_ms']) / 1000:.0f} s" if e["event_ms"] else "-"
        print(f"{e['cas']:<15} {(e['capteur'] or 'capteur-1 (malformé)'):<28} "
              f"{heure(e['event_ms']) if e['event_ms'] else '-':<13} {retard:>7} {e['partition']!s:>5} "
              f"{e['offset']!s:>8}  {e['attendu']}")

    print(f"\nAttente de {ATTENTE_S} s (quelques micro-lots Spark), puis vérification dans MongoDB")
    time.sleep(ATTENTE_S)
    db = MongoClient(MONGO_URL, serverSelectionTimeoutMS=10000).get_default_database()
    resultats = verifier(db)
    print(f"\nBilan : {sum(resultats)}/{len(resultats)} vérifications réussies")
    sys.exit(0 if all(resultats) else 1)


if __name__ == "__main__":
    main()

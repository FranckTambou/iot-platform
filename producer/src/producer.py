"""Simulateur de capteurs : toutes les 500 ms, une mesure par capteur et par type sur iot.mesures.

La clé Kafka est capteur_id : toutes les mesures d'un capteur vont dans la même partition.
Une anomalie (pic) est injectée toutes les ANOMALIE_PERIODE_S secondes sur un couple tiré au hasard.
"""

import json
import logging
import os
import random
import signal
import time

from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient

from capteurs import TYPES, Simulateur, identifiants

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "service-kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")
NB_PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "6"))
PERIODE_S = int(os.getenv("PERIODE_MS", "500")) / 1000
ANOMALIE_PERIODE_S = float(os.getenv("ANOMALIE_PERIODE_S", "40"))
GRAINE = int(os.getenv("SIMULATION_GRAINE", "42"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
log = logging.getLogger("producer")

en_marche = True
compteurs = {"envoyes": 0, "erreurs": 0}
# le healthcheck du conteneur vérifie que ce fichier a été touché il y a moins de 30 s
VIVANT = "/tmp/vivant"


def marquer_vivant():
    try:
        with open(VIVANT, "w") as fichier:
            fichier.write(str(int(time.time())))
    except OSError as erreur:
        log.warning("fichier %s impossible à écrire : %s", VIVANT, erreur)


def arreter(signum, frame):
    global en_marche
    en_marche = False


def attendre_topic(admin):
    """Attend que le topic existe (il est créé par service-kafka-init). Pause doublée à chaque essai."""
    pause = 1
    while en_marche:
        try:
            meta = admin.list_topics(topic=TOPIC, timeout=5)
            topic = meta.topics.get(TOPIC)
            if topic is not None and topic.error is None and topic.partitions:
                if len(topic.partitions) != NB_PARTITIONS:
                    log.warning("le topic %s a %d partitions, %d attendues", TOPIC, len(topic.partitions), NB_PARTITIONS)
                return len(topic.partitions)
            log.info("topic %s pas encore prêt, nouvel essai dans %ss", TOPIC, pause)
        except KafkaException as erreur:
            log.warning("Kafka injoignable (%s), nouvel essai dans %ss", erreur, pause)
        time.sleep(pause)
        pause = min(pause * 2, 30)
    return 0


def rapport_livraison(erreur, message):
    if erreur is not None:
        compteurs["erreurs"] += 1
        log.error("message non livré (clé %s) : %s", message.key(), erreur)
    else:
        compteurs["envoyes"] += 1


def envoyer(producteur, mesure):
    valeur = json.dumps(mesure).encode()
    cle = mesure["capteur_id"].encode()
    while True:
        try:
            producteur.produce(TOPIC, value=valeur, key=cle, on_delivery=rapport_livraison)
            return
        except BufferError:
            # file d'envoi pleine (broker lent ou coupé) : on laisse partir des messages puis on réessaie
            producteur.poll(1)


def main():
    signal.signal(signal.SIGTERM, arreter)
    signal.signal(signal.SIGINT, arreter)

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    nb = attendre_topic(admin)
    log.info("topic %s prêt (%d partitions), envoi toutes les %d ms", TOPIC, nb, PERIODE_S * 1000)

    producteur = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        # pas de doublon créé par les nouvelles tentatives du producteur lui-même
        "enable.idempotence": True,
        "linger.ms": 20,
        # même répartition par clé que le client Java de Kafka
        "partitioner": "murmur2_random",
        # reconnexion automatique de librdkafka si le broker tombe : pause croissante jusqu'à 10 s
        "reconnect.backoff.ms": 500,
        "reconnect.backoff.max.ms": 10000,
        "message.timeout.ms": 300000,
    })

    simulateur = Simulateur(GRAINE)
    capteurs = identifiants()
    prochain = time.monotonic()
    prochaine_anomalie = time.monotonic() + ANOMALIE_PERIODE_S
    dernier_bilan = time.monotonic()
    livres_au_dernier_signal, dernier_signal = 0, 0.0

    while en_marche:
        anomalie = None
        if time.monotonic() >= prochaine_anomalie:
            anomalie = (random.choice(capteurs), random.choice(TYPES))
            prochaine_anomalie += ANOMALIE_PERIODE_S

        for capteur_id in capteurs:
            for type_mesure in TYPES:
                event_time = time.time_ns() // 1_000_000  # temps événementiel, en ms
                est_anomalie = anomalie == (capteur_id, type_mesure)
                mesure = {
                    "capteur_id": capteur_id,
                    "type": type_mesure,
                    "valeur": simulateur.valeur(capteur_id, type_mesure, event_time / 1000, est_anomalie),
                    "event_time": event_time,
                }
                envoyer(producteur, mesure)
                if est_anomalie:
                    log.info("anomalie injectée : %s %s = %s (event_time %d)",
                             capteur_id, type_mesure, mesure["valeur"], event_time)
        producteur.poll(0)

        # sain = des messages ont vraiment été livrés à Kafka depuis le dernier signal
        if time.monotonic() - dernier_signal >= 5 and compteurs["envoyes"] > livres_au_dernier_signal:
            marquer_vivant()
            livres_au_dernier_signal, dernier_signal = compteurs["envoyes"], time.monotonic()

        if time.monotonic() - dernier_bilan >= 60:
            log.info("bilan : %d messages livrés, %d erreurs", compteurs["envoyes"], compteurs["erreurs"])
            dernier_bilan = time.monotonic()

        # cadence fixe de 500 ms : on vise l'instant prévu, pas « 500 ms après la fin de l'envoi »
        prochain += PERIODE_S
        attente = prochain - time.monotonic()
        if attente > 0:
            time.sleep(attente)
        else:
            prochain = time.monotonic()

    log.info("arrêt demandé, envoi des derniers messages")
    producteur.flush(10)


if __name__ == "__main__":
    main()

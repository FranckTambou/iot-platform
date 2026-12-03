"""Job Spark Structured Streaming sur le topic iot.mesures.

Deux requêtes lisent le topic, chacune avec son checkpoint :

- « mesures » : chaque message valide va dans la collection mesures, chaque message malformé
  dans dlq (avec le message brut, la raison et l'heure du rejet). Ensuite on cherche les
  anomalies (section 3.2 du sujet) et on résout les alertes ;
- « agregats » : moyenne, min, max, écart-type et nombre de mesures par (capteur_id, type), sur
  des fenêtres de 30 s qui glissent de 10 s, en temps événementiel (event_time), avec un
  watermark d'une minute. Les doublons stricts sont retirés avant le calcul.

Toutes les écritures MongoDB sont idempotentes : rejouer un micro-lot après un crash redonne
exactement le même état (voir README, décisions 5 et 6).
"""

import json
import logging
import os
import socket
import time
from datetime import datetime, timezone

from pymongo import ASCENDING, DESCENDING, MongoClient, UpdateOne
from pymongo.errors import BulkWriteError, PyMongoError
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

import anomalies

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "service-kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")
NB_PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "6"))
MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/checkpoints")
PROJET = os.getenv("COMPOSE_PROJECT_NAME", "iot-platform")
SERVICE = os.getenv("NOM_SERVICE", "service-spark")
TRIGGER = os.getenv("SPARK_TRIGGER_S", "5") + " seconds"
REPRISE_S = int(os.getenv("REPRISE_S", "180"))
MAX_OFFSETS = os.getenv("MAX_OFFSETS_PAR_LOT", "20000")
# toutes les VERIF_S secondes : on recompte les instances et on met à jour le fichier du healthcheck
VERIF_S = 10
VIVANT = "/tmp/vivant"

TYPES = ("temperature", "humidite", "vibration")
CHAMPS = ("capteur_id", "type", "valeur", "event_time")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
log = logging.getLogger("streaming")

client = MongoClient(MONGO_URL, serverSelectionTimeoutMS=5000, tz_aware=True)
db = client.get_default_database()

INDEX = {
    "agregats": [
        ([("capteur_id", ASCENDING), ("type", ASCENDING), ("fenetre_debut", ASCENDING)],
         {"unique": True, "name": "cle_metier_unique"}),
        ([("capteur_id", ASCENDING), ("type", ASCENDING), ("fenetre_debut", DESCENDING)],
         {"name": "capteur_type_fenetre_desc"}),
    ],
    "mesures": [
        ([("capteur_id", ASCENDING), ("type", ASCENDING), ("event_time", DESCENDING)], {"name": "capteur_type_temps"}),
        ([("event_time", ASCENDING)], {"name": "temps"}),
    ],
    "alertes": [
        ([("statut", ASCENDING), ("event_time", DESCENDING)], {"name": "statut_temps"}),
        ([("capteur_id", ASCENDING), ("type", ASCENDING), ("event_time", DESCENDING)], {"name": "capteur_type_temps"}),
    ],
    "dlq": [([("arrivee_kafka", ASCENDING)], {"name": "arrivee"})],
}


# ---------- MongoDB : reconnexion et écritures idempotentes ----------

def avec_reprise(action, quoi, essais=5):
    """Réessaie une écriture si MongoDB ne répond pas, avec une pause qui double (1, 2, 4, 8 s).
    Après le dernier essai l'erreur remonte : le micro-lot échoue, n'est pas validé dans le
    checkpoint, et sera rejoué au redémarrage de la requête."""
    pause = 1
    for essai in range(1, essais + 1):
        try:
            return action()
        except PyMongoError as erreur:
            if essai == essais:
                raise
            log.warning("%s : MongoDB indisponible (%s), nouvel essai dans %ss", quoi, erreur, pause)
            time.sleep(pause)
            pause *= 2


def ecrire_en_masse(collection, operations):
    """bulk_write qui ignore les clés en double (code 11000).

    Pour les agrégats, une clé en double veut dire qu'une version plus complète de la fenêtre
    est déjà en base (voir ecrire_agregats) : on la garde. Les autres erreurs remontent."""
    if not operations:
        return
    try:
        collection.bulk_write(operations, ordered=False)
    except BulkWriteError as erreur:
        autres = [e for e in erreur.details.get("writeErrors", []) if e.get("code") != 11000]
        if autres or erreur.details.get("writeConcernErrors"):
            raise


def attendre_mongo():
    pause = 1
    while True:
        try:
            client.admin.command("ping")
            return
        except PyMongoError as erreur:
            log.warning("MongoDB pas encore joignable (%s), nouvel essai dans %ss", erreur, pause)
            time.sleep(pause)
            pause = min(pause * 2, 30)


def creer_index():
    for collection, index in INDEX.items():
        for cles, options in index:
            db[collection].create_index(cles, **options)


def en_date(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def en_utc(d):
    """Les timestamps collectés depuis Spark sont naïfs, en UTC (spark.sql.session.timeZone)."""
    return d.replace(tzinfo=timezone.utc) if d.tzinfo is None else d


# ---------- requête « mesures » : mesures brutes, DLQ, anomalies ----------

def traiter_lot_mesures(df, batch_id):
    lignes = df.collect()
    if not lignes:
        return
    valides, mesures_ops, dlq_ops = [], [], []
    rejete_a = datetime.now(timezone.utc)
    for r in lignes:
        if r["raison"] is None:
            m = {
                "capteur_id": r["capteur_id"],
                "type": r["type"],
                "valeur": float(r["valeur"]),
                "event_ms": int(r["event_ms"]),
            }
            valides.append(m)
            doc = {
                "capteur_id": m["capteur_id"],
                "type": m["type"],
                "valeur": m["valeur"],
                "event_time": en_date(m["event_ms"]),
                "arrivee_kafka": en_utc(r["arrivee_kafka"]),
                "kafka": {"partition": r["partition"], "offset": r["offset"]},
            }
            # _id = la mesure elle-même : un doublon strict ou un lot rejoué retombe sur le même document
            cle = f'{m["capteur_id"]}|{m["type"]}|{m["event_ms"]}'
            mesures_ops.append(UpdateOne({"_id": cle}, {"$setOnInsert": doc}, upsert=True))
        else:
            # _id = position dans Kafka : rejouer le lot ne crée pas une deuxième entrée
            cle = f'{TOPIC}-{r["partition"]}-{r["offset"]}'
            doc = {
                "message_brut": r["brut"],
                "raison": r["raison"],
                "rejete_a": rejete_a,
                "arrivee_kafka": en_utc(r["arrivee_kafka"]),
                "kafka": {"partition": r["partition"], "offset": r["offset"]},
            }
            dlq_ops.append(UpdateOne({"_id": cle}, {"$setOnInsert": doc}, upsert=True))

    avec_reprise(lambda: ecrire_en_masse(db.mesures, mesures_ops), f"mesures lot {batch_id}")
    avec_reprise(lambda: ecrire_en_masse(db.dlq, dlq_ops), f"dlq lot {batch_id}")
    if dlq_ops:
        log.info("lot %d : %d messages en DLQ", batch_id, len(dlq_ops))
    avec_reprise(lambda: chercher_anomalies(valides, batch_id), f"anomalies lot {batch_id}")


def stats_fenetre(capteur_id, type_mesure, debut_ms, fin_ms):
    res = list(db.mesures.aggregate([
        {"$match": {"capteur_id": capteur_id, "type": type_mesure,
                    "event_time": {"$gte": en_date(debut_ms), "$lt": en_date(fin_ms)}}},
        {"$group": {"_id": None, "moyenne": {"$avg": "$valeur"},
                    "ecart_type": {"$stdDevSamp": "$valeur"}, "nb": {"$sum": 1}}},
    ]))
    if not res:
        return None, None, 0
    return res[0]["moyenne"], res[0]["ecart_type"], res[0]["nb"]


def chercher_anomalies(valides, batch_id):
    # une requête de stats par fenêtre de référence, pas par mesure
    groupes = {}
    for m in valides:
        ref = anomalies.fenetre_reference(m["event_ms"])
        groupes.setdefault((m["capteur_id"], m["type"], ref), []).append(m)

    alertes_ops = []
    for (capteur_id, type_mesure, (debut, fin)), mesures in groupes.items():
        moyenne, ecart_type, nb = stats_fenetre(capteur_id, type_mesure, debut, fin)
        for m in mesures:
            if not anomalies.est_anomalie(m["valeur"], moyenne, ecart_type, nb):
                continue
            doc = {
                "capteur_id": capteur_id,
                "type": type_mesure,
                "valeur": m["valeur"],
                "event_time": en_date(m["event_ms"]),
                "statut": "active",
                "ecart": abs(m["valeur"] - moyenne),
                "seuil": anomalies.NB_ECARTS_TYPES * ecart_type,
                "reference": {"fenetre_debut": en_date(debut), "fenetre_fin": en_date(fin),
                              "moyenne": moyenne, "ecart_type": ecart_type, "nb_mesures": nb},
                "detectee_a": datetime.now(timezone.utc),
            }
            cle = f'{capteur_id}|{type_mesure}|{m["event_ms"]}'
            # $setOnInsert : un lot rejoué ne remet pas « active » une alerte déjà résolue
            alertes_ops.append(UpdateOne({"_id": cle}, {"$setOnInsert": doc}, upsert=True))
    ecrire_en_masse(db.alertes, alertes_ops)
    if alertes_ops:
        log.info("lot %d : %d alerte(s) levée(s)", batch_id, len(alertes_ops))
    resoudre_alertes(valides)


def resoudre_alertes(valides):
    """Une alerte active passe à « resolue » dès qu'une fenêtre complète, postérieure à l'alerte,
    ne contient plus de valeur hors seuil pour le même couple."""
    actives = {(a["capteur_id"], a["type"]) for a in
               db.alertes.find({"statut": "active"}, {"capteur_id": 1, "type": 1})}
    if not actives:
        return
    dernier = {}
    for m in valides:
        cle = (m["capteur_id"], m["type"])
        dernier[cle] = max(dernier.get(cle, 0), m["event_ms"])
    for (capteur_id, type_mesure), event_ms in dernier.items():
        if (capteur_id, type_mesure) not in actives:
            continue
        debut, fin = anomalies.fenetre_de_resolution(event_ms)
        periode = {"$gte": en_date(debut), "$lt": en_date(fin)}
        if db.mesures.count_documents({"capteur_id": capteur_id, "type": type_mesure, "event_time": periode}) == 0:
            continue  # fenêtre vide : on ne peut rien conclure
        if db.alertes.count_documents({"capteur_id": capteur_id, "type": type_mesure, "event_time": periode}):
            continue  # encore une valeur hors seuil dans la fenêtre
        res = db.alertes.update_many(
            {"capteur_id": capteur_id, "type": type_mesure, "statut": "active", "event_time": {"$lt": en_date(debut)}},
            {"$set": {"statut": "resolue", "resolue_a": en_date(fin),
                      "fenetre_resolution": {"debut": en_date(debut), "fin": en_date(fin)}}},
        )
        if res.modified_count:
            log.info("%d alerte(s) résolue(s) pour %s %s", res.modified_count, capteur_id, type_mesure)


# ---------- requête « agregats » : fenêtres glissantes ----------

def ecrire_agregats(df, batch_id):
    lignes = df.collect()
    operations = []
    for r in lignes:
        debut = en_utc(r["window"]["start"])
        doc = {
            "capteur_id": r["capteur_id"],
            "type": r["type"],
            "fenetre_debut": debut,
            "fenetre_fin": en_utc(r["window"]["end"]),
            "moyenne": r["moyenne"],
            "minimum": r["minimum"],
            "maximum": r["maximum"],
            "ecart_type": r["ecart_type"],
            "nb_mesures": r["nb_mesures"],
        }
        cle = f'{r["capteur_id"]}|{r["type"]}|{debut.strftime("%Y-%m-%dT%H:%M:%SZ")}'
        # upsert sur la clé métier, mais seulement si on a au moins autant de mesures qu'en base.
        # En mode update, une fenêtre ne fait que grossir ; une version avec moins de mesures vient
        # d'un recalcul partiel (nouvelle instance, nouveau checkpoint) et ne doit pas écraser la bonne.
        # Dans ce cas le filtre ne trouve rien, l'insertion bute sur le _id existant (11000), ignoré.
        operations.append(UpdateOne({"_id": cle, "nb_mesures": {"$lte": r["nb_mesures"]}},
                                    {"$set": doc}, upsert=True))
    avec_reprise(lambda: ecrire_en_masse(db.agregats, operations), f"agrégats lot {batch_id}")


# ---------- lecture de Kafka et préparation ----------

SCHEMA = T.StructType([T.StructField(c, T.StringType()) for c in CHAMPS])


def instances():
    """Rang de cette instance (0, 1, ...) et nombre d'instances du service en marche.

    docker compose nomme les conteneurs iot-platform-service-spark-1, -2... et le DNS de Docker
    résout le nom de chaque conteneur démarré. On essaie les noms 1 à NB_PARTITIONS (plus
    d'instances que de partitions ne servirait à rien) : ceux qui répondent donnent le nombre
    d'instances, et la position de celui qui a l'adresse IP de ce conteneur donne son rang.
    (La recherche inverse sur l'IP ne marche pas : /etc/hosts renvoie l'identifiant du
    conteneur, pas son nom.) Rang None si ce conteneur n'est pas dans la liste."""
    try:
        mon_ip = socket.gethostbyname(socket.gethostname())
    except OSError as erreur:
        log.warning("adresse IP du conteneur introuvable : %s", erreur)
        return None, 1
    en_marche = []
    for numero in range(1, NB_PARTITIONS + 1):
        try:
            en_marche.append({info[4][0] for info in socket.getaddrinfo(f"{PROJET}-{SERVICE}-{numero}", None)})
        except socket.gaierror:
            continue
    rang = next((i for i, adresses in enumerate(en_marche) if mon_ip in adresses), None)
    return rang, max(len(en_marche), 1)


def partitions_attribuees():
    """Partitions lues par cette instance : toutes si elle est seule, sinon celles où p % n == rang.

    Le connecteur Kafka de Spark ne partage pas les partitions entre plusieurs applications
    comme un groupe de consommateurs : on fait le partage nous-mêmes. Rien à déclarer :
    docker compose up --scale service-spark=2 suffit, chaque instance compte les autres."""
    rang, nombre = instances()
    if nombre <= 1:
        return None, rang, nombre
    if rang is None:
        log.warning("rang d'instance inconnu : cette instance lit toutes les partitions "
                    "(résultat toujours juste grâce aux écritures idempotentes, mais travail en double)")
        return None, rang, nombre
    return [p for p in range(NB_PARTITIONS) if p % nombre == rang], rang, nombre


def marquer_vivant():
    """Le healthcheck du conteneur vérifie que ce fichier a été touché il y a moins d'une minute."""
    try:
        with open(VIVANT, "w") as fichier:
            fichier.write(str(int(time.time())))
    except OSError as erreur:
        log.warning("fichier %s impossible à écrire : %s", VIVANT, erreur)


def lire_kafka(spark, partitions):
    lecteur = spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
    if partitions is None:
        lecteur = lecteur.option("subscribe", TOPIC)
        toutes = list(range(NB_PARTITIONS))
    else:
        lecteur = lecteur.option("assign", json.dumps({TOPIC: partitions}))
        toutes = partitions
    # Ne sert qu'au tout premier démarrage d'un checkpoint : on relit les REPRISE_S dernières
    # secondes. Ensuite Spark repart toujours des offsets enregistrés dans le checkpoint.
    depuis_ms = int(time.time() * 1000) - REPRISE_S * 1000
    return (lecteur
            .option("startingOffsetsByTimestamp", json.dumps({TOPIC: {str(p): depuis_ms for p in toutes}}))
            .option("startingOffsetsByTimestampStrategy", "latest")
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", MAX_OFFSETS)
            .load())


def classer(brut):
    """Ajoute la colonne raison : vide si le message est valide, sinon la cause du rejet.
    Aucune exception possible ici : un message invalide devient une ligne avec une raison."""
    lu = brut.select(
        F.col("value").cast("string").alias("brut"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("arrivee_kafka"),
    ).withColumn("j", F.from_json(F.col("brut"), SCHEMA))

    valeur = F.col("j.valeur").cast("double")
    event_ms = F.col("j.event_time").cast("long")
    manquants = F.concat_ws(",", *[F.when(F.col("j." + c).isNull(), F.lit(c)) for c in CHAMPS])
    raison = (
        F.when(F.col("brut").isNull() | F.get_json_object(F.col("brut"), "$").isNull(), F.lit("json_invalide"))
        .when(manquants != "", F.concat(F.lit("champ_manquant:"), manquants))
        .when(valeur.isNull() | F.isnan(valeur) | (F.abs(valeur) == float("inf")), F.lit("valeur_non_numerique"))
        .when(event_ms.isNull() | (event_ms <= 0), F.lit("event_time_invalide"))
        .when(~F.col("j.type").isin(*TYPES), F.lit("type_inconnu"))
    )
    return lu.select(
        "brut", "partition", "offset", "arrivee_kafka",
        raison.alias("raison"),
        F.col("j.capteur_id").alias("capteur_id"),
        F.col("j.type").alias("type"),
        valeur.alias("valeur"),
        event_ms.alias("event_ms"),
    )


def chemin_checkpoint(nom, partitions):
    suffixe = "toutes" if partitions is None else "p" + "-".join(str(p) for p in partitions)
    return os.path.join(CHECKPOINT_DIR, f"{nom}-{suffixe}")


def dernier_lot_valide(chemin):
    try:
        lots = [int(f) for f in os.listdir(os.path.join(chemin, "commits")) if f.isdigit()]
        return max(lots) if lots else None
    except OSError:
        return None


def annoncer_reprise(nom, chemin):
    lot = dernier_lot_valide(chemin)
    if lot is None:
        log.info("[%s] nouveau checkpoint %s : lecture des %d dernières secondes du topic", nom, chemin, REPRISE_S)
    else:
        log.info("[%s] reprise depuis le checkpoint %s, dernier lot validé : %d", nom, chemin, lot)


def demarrer_mesures(spark, partitions):
    chemin = chemin_checkpoint("mesures", partitions)
    annoncer_reprise("mesures", chemin)
    return (classer(lire_kafka(spark, partitions))
            .writeStream
            .queryName("mesures")
            .foreachBatch(traiter_lot_mesures)
            .option("checkpointLocation", chemin)
            .trigger(processingTime=TRIGGER)
            .start())


def demarrer_agregats(spark, partitions):
    chemin = chemin_checkpoint("agregats", partitions)
    annoncer_reprise("agregats", chemin)
    valides = (classer(lire_kafka(spark, partitions))
               .filter(F.col("raison").isNull())
               .withColumn("event_time", (F.col("event_ms") / 1000).cast("timestamp")))
    agregats = (valides
                .withWatermark("event_time", "1 minute")
                # doublons stricts : même capteur, même type, même instant -> une seule mesure
                .dropDuplicatesWithinWatermark(["capteur_id", "type", "event_time"])
                .groupBy(
                    F.col("capteur_id"),
                    F.col("type"),
                    F.window(F.col("event_time"), "30 seconds", "10 seconds"))
                .agg(
                    F.avg("valeur").alias("moyenne"),
                    F.min("valeur").alias("minimum"),
                    F.max("valeur").alias("maximum"),
                    F.stddev("valeur").alias("ecart_type"),
                    F.count("*").alias("nb_mesures")))
    return (agregats.writeStream
            .queryName("agregats")
            .outputMode("update")
            .foreachBatch(ecrire_agregats)
            .option("checkpointLocation", chemin)
            .trigger(processingTime=TRIGGER)
            .start())


def surveiller(spark, partitions):
    """Attend qu'une requête s'arrête. Toutes les VERIF_S secondes, signale au healthcheck que les
    deux requêtes tournent, et regarde si des instances sont apparues ou parties.
    Renvoie True si la répartition des partitions a changé : il faut relancer les requêtes."""
    while not spark.streams.awaitAnyTermination(VERIF_S):
        if len(spark.streams.active) == 2:
            marquer_vivant()
        nouvelles, rang, nombre = partitions_attribuees()
        if nouvelles != partitions:
            log.info("%d instance(s) en marche maintenant : nouvelle répartition des partitions", nombre)
            return True
    return False


def main():
    attendre_mongo()
    creer_index()

    spark = (SparkSession.builder
             .appName("iot-streaming")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(NB_PARTITIONS))
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    pause = 5
    while True:
        partitions, rang, nombre = partitions_attribuees()
        log.info("instance %s sur %d, partitions lues : %s", rang, nombre,
                 "toutes" if partitions is None else partitions)
        nouvelle_repartition = False
        try:
            demarrer_mesures(spark, partitions)
            demarrer_agregats(spark, partitions)
            nouvelle_repartition = surveiller(spark, partitions)
            if not nouvelle_repartition:
                log.error("une requête s'est arrêtée sans erreur")
        except Exception as erreur:  # une requête est tombée (Kafka ou MongoDB coupé trop longtemps)
            log.error("requête arrêtée : %s", erreur)
        # on arrête tout et on relance depuis les checkpoints : le lot en cours sera rejoué
        for requete in spark.streams.active:
            requete.stop()
        spark.streams.resetTerminated()
        if nouvelle_repartition:
            # chaque ensemble de partitions a son checkpoint : relance tout de suite, sans pause
            pause = 5
            continue
        log.info("redémarrage des requêtes dans %ss", pause)
        time.sleep(pause)
        pause = min(pause * 2, 60)


if __name__ == "__main__":
    main()

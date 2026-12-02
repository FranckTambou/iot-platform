"""DAG iot_consolidation_quotidienne : consolidation de la journée J-1, chaque jour à 02:00 (UTC).

extract >> quality_check >> consolidate >> export_parquet

La journée traitée vient de la date logique du run (data_interval_start), jamais de
datetime.now() : un run du 05/12 à 02:00 traite le 04/12, et un backfill du 01/12 retraite
exactement le 01/12, quel que soit le jour où on le lance.
"""

import logging
import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import pendulum
import pyarrow as pa
import pyarrow.parquet as pq
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator
from pymongo import MongoClient, ReplaceOne

MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
DATA_LAKE = os.getenv("DATA_LAKE_DIR", "/opt/airflow/data-lake")
FICHIER_ALERTES = os.getenv("AIRFLOW_ALERTES_LOG", "/opt/airflow/logs/alertes_airflow.log")
VOLUME_MIN = int(os.getenv("QUALITE_VOLUME_MIN", "1000"))
TAUX_DLQ_MAX = float(os.getenv("QUALITE_TAUX_DLQ_MAX", "0.02"))
TAILLE_PAQUET = 100_000

# bornes physiques des capteurs simulés (fiches techniques usuelles)
BORNES = {"temperature": (-40.0, 85.0), "humidite": (0.0, 100.0), "vibration": (0.0, 1000.0)}

SCHEMA_MESURES = pa.schema([
    ("_id", pa.string()),
    ("capteur_id", pa.string()),
    ("type", pa.string()),
    ("valeur", pa.float64()),
    ("event_time", pa.timestamp("ms", tz="UTC")),
])

log = logging.getLogger(__name__)


def base():
    client = MongoClient(MONGO_URL, serverSelectionTimeoutMS=10000, tz_aware=True)
    return client, client.get_default_database()


def journee(context):
    """[J-1 00:00, J 00:00) en UTC, à partir de la date logique du run."""
    debut = context["data_interval_start"].in_timezone("UTC").start_of("day")
    return debut, debut.add(days=1)


def ecrire_parquet_atomique(table, chemin):
    """Écrit dans un fichier temporaire puis le renomme : jamais de fichier à moitié écrit,
    et rejouer la journée remplace le fichier au lieu d'en ajouter un deuxième."""
    os.makedirs(os.path.dirname(chemin), exist_ok=True)
    temporaire = chemin + ".tmp"
    pq.write_table(table, temporaire)
    os.replace(temporaire, chemin)


def alerter_echec(context):
    """Appelé quand une tâche échoue pour de bon (après ses retries) : une ligne dans alertes_airflow.log."""
    ti = context["task_instance"]
    ligne = (f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} | ECHEC | dag={ti.dag_id} "
             f"| tache={ti.task_id} | date_logique={context['logical_date']} | essai={ti.try_number} "
             f"| erreur={context.get('exception')}\n")
    os.makedirs(os.path.dirname(FICHIER_ALERTES), exist_ok=True)
    with open(FICHIER_ALERTES, "a", encoding="utf-8") as f:
        f.write(ligne)
    log.error("alerte écrite dans %s : %s", FICHIER_ALERTES, ligne.strip())


def extraire(**context):
    """Mesures brutes de J-1 -> data-lake/staging/date=J-1/mesures.parquet, triées par _id."""
    debut, fin = journee(context)
    jour = debut.to_date_string()
    chemin = os.path.join(DATA_LAKE, "staging", f"date={jour}", "mesures.parquet")
    temporaire = chemin + ".tmp"
    os.makedirs(os.path.dirname(chemin), exist_ok=True)

    client, db = base()
    total = 0
    with client:
        # tri sur _id : même ordre à chaque run, donc mêmes arrondis dans les calculs qui suivent
        curseur = db.mesures.find(
            {"event_time": {"$gte": debut, "$lt": fin}},
            {"capteur_id": 1, "type": 1, "valeur": 1, "event_time": 1},
        ).sort("_id", 1).batch_size(10_000)
        with pq.ParquetWriter(temporaire, SCHEMA_MESURES) as ecrivain:
            paquet = []
            for doc in curseur:
                paquet.append(doc)
                if len(paquet) >= TAILLE_PAQUET:
                    ecrivain.write_table(pa.Table.from_pylist(paquet, schema=SCHEMA_MESURES))
                    total += len(paquet)
                    paquet = []
            if paquet:
                ecrivain.write_table(pa.Table.from_pylist(paquet, schema=SCHEMA_MESURES))
                total += len(paquet)

    if total == 0:
        os.remove(temporaire)
        raise ValueError(f"aucune mesure trouvée pour le {jour} (entre {debut} et {fin})")
    os.replace(temporaire, chemin)
    log.info("%d mesures du %s extraites dans %s", total, jour, chemin)
    return chemin


def controler(**context):
    debut, fin = journee(context)
    jour = debut.to_date_string()
    chemin = context["ti"].xcom_pull(task_ids="extract")
    df = pd.read_parquet(chemin, columns=["type", "valeur"])
    n = len(df)
    problemes = []

    if n < VOLUME_MIN:
        problemes.append(f"volume trop faible : {n} mesures, il en faut au moins {VOLUME_MIN}")

    for type_mesure, (bas, haut) in BORNES.items():
        valeurs = df.loc[df["type"] == type_mesure, "valeur"]
        hors = int(((valeurs < bas) | (valeurs > haut)).sum())
        if hors:
            problemes.append(f"{hors} valeurs de {type_mesure} hors des bornes physiques [{bas}, {haut}]")
    inconnus = int((~df["type"].isin(list(BORNES))).sum())
    if inconnus:
        problemes.append(f"{inconnus} mesures d'un type inconnu")

    client, db = base()
    with client:
        nb_dlq = db.dlq.count_documents({"arrivee_kafka": {"$gte": debut, "$lt": fin}})
    taux = nb_dlq / (n + nb_dlq) if n + nb_dlq else 0.0
    if taux >= TAUX_DLQ_MAX:
        problemes.append(f"taux de messages en DLQ de {taux:.2%} ({nb_dlq} sur {n + nb_dlq}), "
                         f"il doit rester sous {TAUX_DLQ_MAX:.0%}")

    log.info("qualité du %s : %d mesures, %d en DLQ (%.2f %%)", jour, n, nb_dlq, 100 * taux)
    if problemes:
        # AirflowFailException : échec immédiat, sans retry. Relancer ne réparera pas des données fausses.
        raise AirflowFailException(f"contrôle qualité du {jour} en échec : " + " ; ".join(problemes))


def consolider(**context):
    debut, fin = journee(context)
    jour = debut.to_date_string()
    chemin = context["ti"].xcom_pull(task_ids="extract")
    df = pd.read_parquet(chemin, columns=["capteur_id", "type", "valeur"])

    stats = (df.groupby(["capteur_id", "type"])["valeur"]
             .agg(moyenne="mean", minimum="min", maximum="max", ecart_type="std", nb_mesures="count")
             .reset_index())

    client, db = base()
    with client:
        nb_alertes = {
            (a["_id"]["capteur_id"], a["_id"]["type"]): a["n"]
            for a in db.alertes.aggregate([
                {"$match": {"event_time": {"$gte": debut, "$lt": fin}}},
                {"$group": {"_id": {"capteur_id": "$capteur_id", "type": "$type"}, "n": {"$sum": 1}}},
            ])
        }
        operations, cles = [], []
        for r in stats.itertuples(index=False):
            cle = f"{jour}|{r.capteur_id}|{r.type}"
            cles.append(cle)
            doc = {
                "date": jour,
                "capteur_id": r.capteur_id,
                "type": r.type,
                "moyenne": round(float(r.moyenne), 6),
                "minimum": float(r.minimum),
                "maximum": float(r.maximum),
                "ecart_type": None if pd.isna(r.ecart_type) else round(float(r.ecart_type), 6),
                "nb_mesures": int(r.nb_mesures),
                "nb_alertes": int(nb_alertes.get((r.capteur_id, r.type), 0)),
            }
            # upsert sur (date, capteur, type) : rejouer la journée réécrit les mêmes documents
            operations.append(ReplaceOne({"_id": cle}, doc, upsert=True))
        db.consolidations_quotidiennes.bulk_write(operations, ordered=False)
        # un couple disparu depuis le run précédent ne doit pas rester en base
        retires = db.consolidations_quotidiennes.delete_many({"date": jour, "_id": {"$nin": cles}}).deleted_count
    log.info("consolidation du %s : %d couples écrits, %d anciens retirés", jour, len(operations), retires)


def exporter(**context):
    debut, _ = journee(context)
    jour = debut.to_date_string()
    client, db = base()
    with client:
        docs = list(db.consolidations_quotidiennes.find({"date": jour}).sort("_id", 1))
    if not docs:
        raise ValueError(f"rien à exporter pour le {jour}")
    df = pd.DataFrame(docs).drop(columns=["_id"])
    dossier = os.path.join(DATA_LAKE, "consolidations", f"date={jour}")
    chemin = os.path.join(dossier, f"consolidation_{jour}.parquet")
    ecrire_parquet_atomique(pa.Table.from_pandas(df, preserve_index=False), chemin)
    # un seul fichier par jour : on retire ce qui traînerait d'un ancien format
    for nom in os.listdir(dossier):
        if nom.endswith(".parquet") and os.path.join(dossier, nom) != chemin:
            os.remove(os.path.join(dossier, nom))
    log.info("%d lignes exportées dans %s", len(df), chemin)
    return chemin


default_args = {
    "owner": "franck",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
    "on_failure_callback": alerter_echec,
}

with DAG(
    dag_id="iot_consolidation_quotidienne",
    description="Consolidation quotidienne des mesures IoT de la veille",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,  # pas de rattrapage automatique au démarrage ; le passé se rejoue avec airflow dags backfill
    max_active_runs=1,
    default_args=default_args,
    tags=["iot", "batch"],
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=extraire)
    quality_check = PythonOperator(task_id="quality_check", python_callable=controler)
    consolidate = PythonOperator(task_id="consolidate", python_callable=consolider)
    export_parquet = PythonOperator(task_id="export_parquet", python_callable=exporter)

    extract >> quality_check >> consolidate >> export_parquet

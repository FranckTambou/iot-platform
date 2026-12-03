# Plateforme IoT temps réel

Pipeline de données pour 10 capteurs simulés (température, humidité, vibration) : ingestion dans Kafka, agrégats par fenêtres glissantes avec Spark Structured Streaming, détection d'anomalies, stockage dans MongoDB, consolidation quotidienne orchestrée par Airflow, et une API REST pour consulter le tout.

Projet réalisé par Franck Kevin TAMBOU NGUEMO.

## Sommaire

1. [Architecture](#1-architecture)
2. [Lancer le projet](#2-lancer-le-projet)
3. [Contenu du dépôt](#3-contenu-du-dépôt)
4. [Démonstrations](#4-démonstrations)
5. [Note de décision d'architecture (ADR)](#5-note-de-décision-darchitecture-adr)
6. [Réponses aux questions](#6-réponses-aux-questions)
7. [Limites et pistes d'amélioration](#7-limites-et-pistes-damélioration)

## 1. Architecture

```mermaid
flowchart LR
    P["service-producer<br/>10 capteurs x 3 types<br/>toutes les 500 ms"] -- "clé = capteur_id" --> K[("service-kafka<br/>topic iot.mesures<br/>6 partitions")]
    I["service-injecteur<br/>cas limites (outil)"] -.-> K
    K --> S1["service-spark<br/>requête mesures<br/>validation, DLQ, anomalies"]
    K --> S2["service-spark<br/>requête agregats<br/>fenêtres 30 s / 10 s<br/>watermark 1 min"]
    S1 --> M[("service-db<br/>MongoDB 7.0")]
    S2 --> M
    M --> A["service-airflow<br/>DAG quotidien 02:00"]
    A --> M
    A --> L[("data-lake<br/>Parquet par date")]
    M --> API["service-api<br/>FastAPI :3001"]
```

Le chemin d'une mesure :

1. Le producteur publie `{"capteur_id", "type", "valeur", "event_time"}` sur `iot.mesures`, avec `capteur_id` comme clé. Kafka range toutes les mesures d'un capteur dans la même partition, dans l'ordre d'envoi.
2. Spark lit le topic avec deux requêtes, chacune avec son checkpoint :
   - **mesures** : un message valide va dans `mesures`, un message malformé va dans `dlq` avec la raison. Puis chaque valeur est comparée à la fenêtre précédente complète de son couple (capteur, type) : au-delà de 2 écarts-types, une alerte part dans `alertes`.
   - **agregats** : moyenne, minimum, maximum, écart-type et nombre de mesures par (capteur, type) sur des fenêtres de 30 s qui avancent de 10 s, en temps événementiel, avec un watermark d'une minute. Résultat dans `agregats`.
3. Chaque nuit à 02:00, Airflow consolide la veille à partir de `mesures` : statistiques par (capteur, type) dans `consolidations_quotidiennes`, et un fichier Parquet par jour dans le volume `data-lake`.
4. L'API lit MongoDB.

Collections MongoDB (base `iot`) :

| Collection | Un document = | Clé (`_id`) | Écrit par |
|---|---|---|---|
| `mesures` | une mesure valide | `capteur|type|event_time en ms` | Spark (requête mesures) |
| `dlq` | un message rejeté, brut, avec sa raison et l'heure du rejet | `topic-partition-offset` | Spark (requête mesures) |
| `alertes` | une valeur hors seuil, `active` puis `resolue` | `capteur|type|event_time en ms` | Spark (requête mesures) |
| `agregats` | une fenêtre de 30 s d'un couple | `capteur|type|début de fenêtre`, index unique sur (capteur_id, type, fenetre_debut) | Spark (requête agregats) |
| `consolidations_quotidiennes` | une journée d'un couple | `date|capteur|type` | Airflow |

## 2. Lancer le projet

Il faut Docker 24+ avec Docker Compose v2, et environ 6 Go de mémoire libre.

```bash
git clone https://github.com/FranckTambou/iot-platform.git
cd iot-platform
cp .env.example .env
docker compose up --build -d
scripts/attendre.sh        # attend que l'API, Airflow et les premiers agrégats soient prêts (2 à 4 min)
scripts/etat.sh            # services, utilisateurs des conteneurs, topic, collections, index
```

| Service | Adresse |
|---|---|
| API (documentation interactive) | http://localhost:3001/docs |
| Airflow (identifiants dans `.env`, `admin` / `admin` par défaut) | http://localhost:8080 |
| MongoDB | `mongodb://localhost:27017/iot`, ou `docker compose exec service-db mongosh iot` |
| Kafka | dans le réseau Docker seulement : `docker compose exec service-kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic iot.mesures` |

Exemples d'appels :

```bash
curl http://localhost:3001/api/capteurs
curl "http://localhost:3001/api/capteurs/capteur-1/agregats?type=temperature&taille=5"
curl "http://localhost:3001/api/alertes?statut=active"
curl "http://localhost:3001/api/consolidations?date=2026-12-01"
```

Sans Docker sur sa machine (c'est mon cas, sans droits administrateur), le dépôt contient une configuration GitHub Codespaces (`.devcontainer/`) : *Code > Codespaces > Create codespace* ouvre une machine de 4 cœurs et 16 Go avec Docker, et les commandes ci-dessus marchent telles quelles. Les ports 8080 et 3001 s'ouvrent dans le navigateur.

Pour tout arrêter : `docker compose down` (garde les volumes), `docker compose down -v` (repart de zéro).

## 3. Contenu du dépôt

```
iot-platform/
├── docker-compose.yml          services, volumes, réseau iot-net, healthchecks
├── .env.example                toutes les variables, avec leur rôle
├── producer/src/producer.py    simulateur : 30 mesures toutes les 500 ms, clé capteur_id, une anomalie toutes les 40 s
├── producer/src/capteurs.py    forme du signal de chaque capteur
├── spark/jobs/streaming.py     les deux requêtes Structured Streaming et les écritures MongoDB
├── spark/jobs/anomalies.py     règle de détection (fenêtre de référence, seuil, exceptions)
├── airflow/dags/consolidation.py   DAG iot_consolidation_quotidienne
├── airflow/scripts/seed_historique.py  remplit des journées passées pour montrer le backfill
├── api/src/main.py             les 4 routes de l'API
├── db/init/01-index.js         index MongoDB créés au premier démarrage
├── tests/inject_edge_cases.py  cas limites injectés dans Kafka, puis vérifiés dans MongoDB
├── tests/test_anomalies.py     tests sans Docker de la règle d'anomalie et du simulateur
├── tests/trace_inject_edge_cases.log  trace d'exécution de l'injection
├── scripts/                    un script par démonstration, plus etat.sh et attendre.sh
└── .github/workflows/integration.yml  lance toute la plateforme et les démos sur GitHub Actions
```

Les services applicatifs tournent sans root : `app` pour le producteur et l'API (créé dans le Dockerfile), `185` (spark) pour Spark, `airflow` pour Airflow. `scripts/etat.sh` affiche l'utilisateur de chaque conteneur (`docker inspect` et `id`).

## 4. Démonstrations

Chaque démonstration de la soutenance a son script, qui affiche lui-même le résultat attendu et le résultat obtenu.

| Démonstration | Commande | Ce qu'on regarde |
|---|---|---|
| Cas limites (2.2) | `scripts/demo_cas_limites.sh` | retards intégrés ou écartés par le watermark, doublons comptés une fois, messages malformés en DLQ, alerte sur le pic. Trace dans `tests/trace_inject_edge_cases.log` |
| Arrêt brutal et reprise (3.3) | `scripts/demo_reprise.sh` | nombre d'agrégats et de clés en double avant et après un `docker kill`, et nombre de mesures des fenêtres pendant l'arrêt (60 attendues) |
| Backfill (4.2) | `scripts/demo_backfill.sh` | backfill de 3 jours lancé deux fois : même empreinte des consolidations et un seul fichier Parquet par jour |
| Deux instances Spark (3.4) | `scripts/demo_scale.sh` | partitions lues par chaque instance, fenêtres toujours complètes, aucune clé en double |
| Partitionnement par clé | `scripts/kafka_partition.sh 0` | les clés lues dans une partition sont toujours les mêmes capteurs |

Pour montrer un échec du contrôle qualité et l'alerte Airflow : `docker compose exec service-airflow python /opt/airflow/scripts/seed_historique.py --jour 2026-11-20 --volume-faible`, puis `docker compose exec service-airflow airflow dags backfill iot_consolidation_quotidienne -s 2026-11-20T02:00:00+00:00 -e 2026-11-20T02:00:00+00:00`. La tâche `quality_check` échoue avec le message « volume trop faible : 900 mesures », et une ligne arrive dans `/opt/airflow/logs/alertes_airflow.log`.

Le workflow GitHub Actions (`.github/workflows/integration.yml`) rejoue toutes ces démonstrations à chaque push sur une machine neuve, ce qui vérifie aussi que `docker compose up --build` marche depuis un clone vide.

### Résultats obtenus

Première exécution complète sur GitHub Actions, le 2 décembre 2026 (machine neuve, environ 12 minutes de plateforme en marche) :

| Vérification | Résultat |
|---|---|
| Utilisateurs | producteur et API `app` (uid 999), Spark `spark` (uid 185), Airflow `airflow` (uid 50000) : aucun service applicatif en root |
| Topic | `iot.mesures`, 6 partitions, facteur de réplication 1 |
| Cas limites | 25 vérifications sur 25 (détail dans `tests/trace_inject_edge_cases.log`) : les 6 retards de 5 à 45 s sont dans leurs fenêtres avec le bon nombre de mesures, les 3 retards de 90 à 150 s sont dans `mesures` mais dans aucune fenêtre, les 5 messages désordonnés sont tous comptés, les 3 messages envoyés deux fois comptent pour 3, les 5 messages malformés sont en DLQ avec la bonne raison, et le pic donne une alerte (écart 8,45 pour un seuil de 0,87) |
| Reprise après `docker kill` | 0 clé en double avant et après ; les 270 fenêtres attendues autour de l'arrêt (30 couples, de 60 s avant à 30 s après) sont toutes là, avec 60 ou 61 mesures chacune : rien n'a été perdu pendant les 30 s d'arrêt |
| Backfill rejoué deux fois | 90 consolidations (3 jours, 30 couples) avec la même empreinte aux deux passages, et un seul fichier Parquet par jour, au contenu identique |
| Alertes | 14 alertes levées pendant l'exécution (une par pic injecté, aucune fausse alerte), dont 13 déjà passées à `resolue` |
| Deux instances Spark | l'instance 0 lit les partitions 0, 2, 4 et l'instance 1 les partitions 1, 3, 5 ; fenêtres complètes (60 mesures), aucune clé en double (deuxième exécution, après correction de la détection du numéro d'instance) |
| Batch contre streaming | écart maximal de 0,056 entre la moyenne du jour et la moyenne simple des fenêtres, 0,021 avec la moyenne pondérée (voir 6.4) |

## 5. Note de décision d'architecture (ADR)

Pour chaque choix : ce qu'on a décidé, pourquoi, et ce que ça coûte.

### 5.1 Kafka en KRaft, un seul nœud

Pas de ZooKeeper : depuis Kafka 3.3, KRaft est prêt pour la production, et c'est un conteneur de moins. Le nœud fait à la fois broker et contrôleur.
**Coût** : un seul broker, donc facteur de réplication 1. Si le volume `kafka-data` est perdu, les messages pas encore lus par Spark sont perdus. En production il faudrait 3 brokers et `min.insync.replicas=2`.

### 5.2 Topic créé par un service ponctuel, création automatique désactivée

`service-kafka-init` crée `iot.mesures` avec 6 partitions puis s'arrête. Le producteur et Spark attendent qu'il ait réussi (`service_completed_successfully`). Avec la création automatique, le premier message aurait créé le topic avec 1 partition, et tout le raisonnement sur les partitions tombait.
**Coût** : un septième conteneur, mais qui ne tourne que quelques secondes.

### 5.3 Clé de partitionnement `capteur_id`

Toutes les mesures d'un capteur vont dans la même partition, dans l'ordre. C'est ce qui rend sûr le passage à plusieurs instances (voir 6.3).
**Coût** : 10 clés sur 6 partitions, la répartition n'est pas égale. Avec le hachage murmur2 de Kafka (le même que celui du client Java, réglé dans le producteur), on obtient :

| Partition | 0 | 1 | 2 | 3 | 4 | 5 |
|---|---|---|---|---|---|---|
| Capteurs | 1, 4, 5, 8 | 3, 6 | 2, 7 | 10 | aucun | 9 |

On le voit dans la trace d'injection : la partition 0 avait reçu deux fois plus de messages que les partitions 1 et 2, et la 4 était vide. Avec deux instances Spark, l'une traite 6 capteurs et l'autre 4. On ne peut pas non plus dépasser 10 consommateurs utiles, puisqu'il n'y a que 10 clés. Une clé plus fine (capteur + type) répartirait mieux, mais les trois mesures d'un capteur ne seraient plus traitées au même endroit.

### 5.4 Image Spark

Le sujet cite `apache/spark-py`, mais cette image s'arrête à Spark 3.4. Pour Spark 3.5 (exigé), le projet Apache publie `apache/spark:3.5.3-python3`, qui est l'image officielle qui lui succède. On garde son utilisateur non privilégié (uid 185). Le connecteur Kafka est téléchargé au build et non au démarrage (`--packages`) : le conteneur démarre sans réseau vers Maven et sans cache Ivy à écrire.

### 5.5 Deux requêtes Structured Streaming

Une requête pour mesures, DLQ et alertes, une pour les agrégats. Chacune a son checkpoint : un problème d'écriture des agrégats ne bloque pas la DLQ, et inversement.
**Coût** : Kafka est lu deux fois. À 60 messages par seconde, c'est négligeable.

### 5.6 Écritures idempotentes (effectively-once)

Spark relit depuis le checkpoint tout micro-lot non validé, donc un lot peut être écrit deux fois (at-least-once). Chaque écriture est faite pour que la deuxième fois ne change rien :

- `mesures` et `alertes` : `_id` = (capteur, type, event_time) et `$setOnInsert`. Un doublon ou un lot rejoué retombe sur le même document. Une alerte déjà résolue ne repasse pas `active`.
- `dlq` : `_id` = (topic, partition, offset), la position du message dans Kafka.
- `agregats` : upsert sur la clé métier (capteur, type, début de fenêtre), avec l'index unique exigé. On ajoute une condition : on n'écrase une fenêtre que si on a au moins autant de mesures qu'en base. En mode `update`, une fenêtre ne fait que grossir ; une version plus petite ne peut venir que d'un recalcul partiel (nouvelle instance qui démarre au milieu d'une fenêtre), et elle ne doit pas remplacer la bonne.

**Coût** : un upsert coûte plus cher qu'un insert, et l'index unique ralentit un peu les écritures. À ce débit ce n'est pas visible.

### 5.7 Doublons stricts

Dans les agrégats : `dropDuplicatesWithinWatermark(capteur_id, type, event_time)` avant le `groupBy`. Dans `mesures` : le `_id`.
**Coût** : Spark ne garde les clés vues que pendant le watermark. Un doublon qui arrive plus d'une minute après l'original n'est pas retiré des agrégats (mais il l'est de `mesures`).

### 5.8 Watermark d'une minute et mode `update`

Les fenêtres sont écrites à chaque micro-lot (toutes les 5 s) puis corrigées par upsert jusqu'à ce que le watermark les ferme. Les retards de moins d'une minute sont donc intégrés.
**Coût** : l'API peut montrer une fenêtre pas encore complète. Avec le mode `append`, on n'écrirait que des fenêtres définitives, mais avec 1 min 30 de retard environ (fin de fenêtre + watermark). Pour une supervision, voir vite compte plus.

### 5.9 Détection d'anomalies

La référence d'une valeur est la fenêtre de 30 s, alignée sur la grille de 10 s, qui finit au début du pas de 10 s où tombe la valeur. Elle est complète en temps événementiel et ne contient jamais la valeur testée. La moyenne et l'écart-type de référence sont recalculés depuis `mesures`, pas lus dans `agregats` : les deux requêtes avancent chacune à leur rythme, et la fenêtre de référence ne serait pas toujours écrite au moment du test. Pas d'alerte sous 5 observations ni si l'écart-type est nul. Une alerte passe à `resolue` dès qu'une fenêtre complète plus récente ne contient plus aucune valeur hors seuil pour le même couple.
**Coût** : une requête MongoDB par fenêtre de référence et par lot (une trentaine toutes les 5 s). Et une valeur en retard qui arrive après le test ne change pas une décision déjà prise.

### 5.10 Forme du signal simulé

Avec un bruit gaussien, la règle des 2 écarts-types sonne sur 4,6 % des valeurs normales. On l'a aussi mesuré avec un bruit uniforme : environ une fausse alerte par minute et par couple, parce que l'écart-type calculé sur 60 valeurs varie trop. Le signal est donc un niveau de base, une oscillation de 10 s (qui tient exactement 3 fois dans une fenêtre) et un petit bruit. Sur 30 couples et 30 minutes simulées, l'écart maximal d'une valeur normale est de 1,79 écart-type : aucune fausse alerte, et chaque pic injecté est détecté (`tests/test_anomalies.py`).
**Coût** : un signal plus régulier qu'un vrai capteur. Sur des données réelles, la règle de ±2σ ferait beaucoup de bruit (voir 7).

### 5.11 Plusieurs instances Spark

Le connecteur Kafka de Spark ne partage pas les partitions entre applications comme un groupe de consommateurs : deux applications qui s'abonnent au topic lisent chacune tout. On fait donc le partage nous-mêmes. docker compose nomme les conteneurs `iot-platform-service-spark-1`, `-2`..., et le DNS de Docker résout le nom de chaque conteneur en marche. Chaque instance essaie ces noms : ceux qui répondent donnent le nombre n d'instances, et celui qui a sa propre adresse IP donne son rang. L'instance de rang r lit les partitions p telles que p % n = r (option `assign`). Elle refait ce compte toutes les 10 s : quand on passe de 1 à 2 instances, celle qui tournait déjà voit arriver la deuxième et relance ses requêtes sur sa moitié. Il n'y a rien à déclarer, `docker compose up -d --scale service-spark=2` suffit. Chaque ensemble de partitions a son propre checkpoint, donc deux instances n'écrivent jamais dans le même.
**Coût** : au changement, la nouvelle répartition démarre un nouveau checkpoint qui relit les 3 dernières minutes du topic ; les fenêtres recalculées en partie ne remplacent pas les bonnes (5.6). Pendant les quelques secondes du changement, une partition peut être lue par les deux instances : le résultat reste juste grâce aux upserts, seul le travail est fait deux fois. Au-delà de 6 instances (le nombre de partitions), les suivantes n'auraient rien à lire.

### 5.12 MongoDB : collections classiques plutôt que time series

Les collections time series de MongoDB ne permettent pas d'index unique, or l'index unique sur (capteur_id, type, fenetre_debut) est le cœur de l'idempotence. On garde des collections classiques avec des index composés. Le cache WiredTiger est limité à 0,5 Go pour que tout tienne sur une machine de 16 Go.

### 5.13 Airflow dans un seul conteneur, SQLite

Scheduler et webserver dans le même conteneur, base SQLite, SequentialExecutor. Le DAG a 4 tâches qui s'enchaînent, il n'a pas besoin de parallélisme, et on évite un conteneur PostgreSQL de plus.
**Coût** : pas fait pour la production (une seule tâche à la fois, SQLite supporte mal les écritures concurrentes). En production : PostgreSQL et LocalExecutor ou CeleryExecutor.

### 5.14 DAG : bornes, passage des données, échecs

- La journée vient de `data_interval_start` (date logique), jamais de `datetime.now()` : un backfill du 29/11 traite le 29/11, quel que soit le jour où on le lance.
- `extract` écrit les mesures de la journée dans un Parquet de staging et ne passe que son chemin par XCom. XCom est stocké dans la base d'Airflow et n'est pas fait pour des centaines de milliers de lignes.
- Les données sont triées par `_id` à l'extraction : même ordre, donc mêmes arrondis à chaque run.
- `quality_check` lève `AirflowFailException` : échec immédiat, sans retry, avec tous les problèmes dans le message. Relancer ne corrige pas des données fausses. Les autres tâches gardent leurs 2 retries avec backoff exponentiel, utiles si MongoDB est momentanément indisponible.
- `consolidate` fait un upsert sur (date, capteur, type) et retire les couples de la journée qui n'existent plus. `export_parquet` écrit dans un fichier temporaire puis le renomme, et supprime tout autre fichier de la partition `date=...` : un seul fichier par jour, jamais à moitié écrit.
- `catchup=False` : pas de rattrapage automatique au premier démarrage (il lancerait un run par jour depuis le 1er novembre). Le passé se rejoue avec `airflow dags backfill`.
- `on_failure_callback` n'est appelé qu'après le dernier retry, donc pour un échec définitif : une ligne dans `alertes_airflow.log`.

### 5.15 API

FastAPI et pymongo, en lecture seule. Les routes sont synchrones : FastAPI les exécute dans un pool de threads, ce qui suffit pour une API de consultation.
**Coût** : moins de requêtes simultanées qu'avec un driver asynchrone (Motor).

### 5.16 Environnement de travail

Je n'ai pas les droits administrateur sur mon poste, donc pas de Docker. Le projet a été développé pour GitHub Codespaces, et chaque push est vérifié de bout en bout sur GitHub Actions.

## 6. Réponses aux questions

### 6.1 Healthchecks et reconnexion (partie 1.1)

**Pourquoi `condition: service_healthy` pour le producteur et Spark.** Un `depends_on` simple attend seulement que le conteneur Kafka soit lancé, pas que le broker accepte des connexions. Kafka met une dizaine de secondes à démarrer. Sans attendre son healthcheck (`kafka-topics --list` qui répond), le producteur échoue à sa première connexion, et Spark plante au démarrage de sa requête parce que le topic n'existe pas. Pour Spark il faut aussi MongoDB prêt, sinon le premier micro-lot ne peut pas écrire. On ajoute `service_completed_successfully` sur `service-kafka-init` : le topic existe avec ses 6 partitions avant le premier message.

**Healthchecks de tous les services.** Kafka, MongoDB, Airflow et l'API ont un test qui interroge le service. Le producteur et Spark n'ont pas de port à interroger : ils écrivent l'heure dans `/tmp/vivant`, et le healthcheck vérifie que ce fichier est récent. Le producteur le fait seulement quand Kafka a confirmé des livraisons (moins de 30 s), Spark quand ses deux requêtes tournent (moins d'une minute). Un producteur qui ne livre plus rien ou un Spark dont les requêtes sont tombées passent donc en `unhealthy`, même si le processus est encore là. `scripts/attendre.sh` attend que les deux soient `healthy`.

**Pourquoi des volumes.** `spark-checkpoints` garde les offsets Kafka déjà traités et l'état des fenêtres ouvertes : c'est ce qui permet de reprendre après un `docker kill` sans perte ni doublon. Sans volume, le checkpoint disparaît avec le conteneur et Spark repartirait de zéro. `mongo-data` garde les données de MongoDB quand le conteneur est supprimé ou reconstruit. `kafka-data` garde les messages : sinon, après un redémarrage, les offsets du checkpoint Spark ne correspondraient plus à rien.

**Reconnexion pendant la vie du service.** Le healthcheck ne protège que le démarrage. Côté code :
- producteur : librdkafka se reconnecte tout seul (`reconnect.backoff.ms` de 500 ms à 10 s) et garde les messages en file jusqu'à 5 minutes (`message.timeout.ms`). Si la file est pleine, on attend qu'elle se vide au lieu de perdre des messages. Au démarrage, il attend que le topic existe en doublant la pause entre deux essais.
- Spark et MongoDB : chaque écriture est réessayée 5 fois avec une pause qui double (1, 2, 4, 8 s). Si MongoDB reste injoignable, le micro-lot échoue sans être validé dans le checkpoint ; la boucle principale relance les requêtes après une pause (5 s, puis 10, jusqu'à 60), et le lot est rejoué. Les écritures étant idempotentes, ce rejeu ne crée pas de doublon.
- Spark et Kafka : le connecteur réessaie de lui-même ; s'il abandonne, même boucle de relance.
- `restart: unless-stopped` relance un conteneur qui tombe tout seul.

### 6.2 Clé de partitionnement et temps événementiel (partie 2.1)

**Pourquoi `key=capteur_id`.** Kafka choisit la partition en hachant la clé : toutes les mesures d'un capteur arrivent dans la même partition, dans leur ordre d'envoi. Sans clé, le producteur les répartit sur toutes les partitions. Si deux instances de traitement recevaient chacune une partie des messages d'un même capteur :
- chacune calculerait une fenêtre avec une partie des valeurs, par exemple 30 mesures sur 60. Moyenne, minimum, maximum et écart-type seraient faux, et `nb_mesures` divisé par deux ;
- les deux écriraient le même document (même capteur, type, fenêtre). Avec un upsert, la dernière écriture écrase l'autre ; avec un insert, l'index unique en rejette une, ou sans index on a deux documents contradictoires. On ne peut pas recombiner deux moyennes et deux écarts-types partiels sans connaître les sommes et les effectifs ;
- chaque instance aurait son propre watermark : une même mesure en retard pourrait être gardée d'un côté et écartée de l'autre ;
- la détection d'anomalies comparerait une valeur à une référence incomplète.

**`event_time`, temps d'arrivée et temps de traitement.** `event_time` est l'instant de la mesure, écrit par le capteur. Le temps d'arrivée est l'horodatage que Kafka met quand il reçoit le message (gardé dans `arrivee_kafka`). Le temps de traitement est l'heure de la machine Spark quand elle traite le micro-lot. Les deux derniers dépendent du réseau, des coupures et de la charge : après un `docker kill`, des messages vieux de 30 s sont traités d'un coup. Le fenêtrage doit se faire sur `event_time`, sinon une mesure tomberait dans une fenêtre différente selon le moment où Spark l'a lue, et rejouer le topic ne redonnerait pas les mêmes agrégats. Le prix à payer est le watermark : il faut décider combien de temps on attend les retardataires (ici une minute).

### 6.3 Passage à l'échelle (partie 3.4)

Avec le partitionnement par `capteur_id`, chaque instance lit des partitions entières (5.11), donc des capteurs entiers. Toutes les mesures d'un couple (capteur, type) passent par la même instance : ses fenêtres sont complètes, son état est au même endroit, et deux instances n'écrivent jamais le même document. Ajouter une instance divise le travail sans changer le résultat (`scripts/demo_scale.sh`).

Avec une clé aléatoire, les mesures d'un capteur seraient dispersées sur les 6 partitions, donc sur les deux instances : on retombe dans les problèmes de 6.2 (fenêtres partielles qui s'écrasent, agrégats faux, watermark différent selon l'instance). Pour s'en sortir, il faudrait un deuxième étage qui regroupe par capteur (un shuffle), ou écrire des sommes partielles qu'on additionne en base.

### 6.4 Moyenne du batch et moyenne du streaming (partie 4.2)

Elles divergent, pour plusieurs raisons :
- **pondération** : la moyenne quotidienne du DAG compte chaque mesure une fois. Les fenêtres glissantes se chevauchent (30 s avec un pas de 10 s), donc chaque mesure est dans 3 fenêtres. La moyenne des moyennes de fenêtres donne le même poids à chaque fenêtre, pas à chaque mesure : une fenêtre de 20 mesures (après une coupure) pèse autant qu'une fenêtre de 60.
- **bords de journée** : les fenêtres à cheval sur minuit contiennent des mesures de la veille ou du lendemain.
- **retards au-delà du watermark** : ils sont dans `mesures` (donc dans le batch), mais pas dans les agrégats.
- **doublons arrivés à plus d'une minute d'écart** : retirés de `mesures` par le `_id`, mais comptés deux fois dans les agrégats.
- **historique** : les journées remplies pour le backfill n'ont pas d'agrégats du tout.

Mesuré avec `scripts/comparer_batch_streaming.sh` sur la journée du 2 décembre (environ 7 minutes de données, 30 couples) :

| | Écart maximal avec la moyenne du batch |
|---|---|
| moyenne simple des fenêtres | 0,056 |
| moyenne des fenêtres pondérée par leur nombre de mesures | 0,021 |

Exemple pour capteur-1 / vibration : batch 55,2200, fenêtres 55,1895, fenêtres pondérées 55,2034. La pondération rattrape la plus grande partie de l'écart : c'est bien l'effet des fenêtres incomplètes (au début et à la fin de la période) qui pèsent autant que les pleines. Le reste vient des bords et du décalage de quelques secondes entre la lecture du DAG (820 mesures par couple) et celle des fenêtres, le flux ayant continué entre les deux. Sur une journée entière, les fenêtres incomplètes ne sont plus qu'aux deux bords et l'écart devient très faible, mais il ne s'annule pas.

Pour un reporting réglementaire, je prendrais la consolidation batch : elle part de toutes les mesures brutes, retards compris, chacune comptée une fois. Elle est déterministe (bornes tirées de la date logique, tri fixe) et peut être recalculée à l'identique par un backfill si une donnée est corrigée. Le streaming sert à réagir vite (supervision, alertes), avec des chiffres provisoires.

### 6.5 Index composé (partie 5)

L'index `{capteur_id: 1, type: 1, fenetre_debut: -1}` sert la route `GET /api/capteurs/{id}/agregats?type=...` : égalité sur `capteur_id` et `type`, puis tri par `fenetre_debut` décroissant et pagination. MongoDB descend directement à l'endroit (capteur, type) de l'index, où les entrées sont déjà rangées par fenêtre de la plus récente à la plus ancienne : il lit les N premières et s'arrête, sans tri en mémoire. Avec trois index séparés, il n'en utiliserait qu'un (par exemple `capteur_id`), filtrerait les autres champs document par document puis trierait tout en mémoire, avec la limite de 100 Mo des tris en mémoire.

L'ordre des champs compte : l'index sert aussi toute requête sur un préfixe (`capteur_id` seul, ou `capteur_id` + `type`), mais pas une requête sur `type` seul. Les champs d'égalité viennent d'abord, le champ de tri ensuite. Sans `type`, la route trie sur `fenetre_debut` puis `type` : l'index sert au filtre sur `capteur_id`, pas au tri.

Le sens `-1` correspond au tri de l'API, mais pour un index sur un seul champ de tri MongoDB sait aussi le parcourir à l'envers. L'index unique `{capteur_id: 1, type: 1, fenetre_debut: 1}` sert d'abord à l'idempotence ; on garde les deux pour suivre le sujet, même si l'un pourrait servir aux deux usages.

## 7. Limites et pistes d'amélioration

- **Règle de ±2σ** : elle suppose un signal propre. Sur de vrais capteurs (bruit gaussien) elle sonnerait sur 4,6 % des valeurs, et un pic gonfle l'écart-type des fenêtres suivantes, ce qui masque un deuxième pic proche. Piste : z-score robuste (médiane et MAD) ou moyenne mobile exponentielle (EWMA).
- **Un seul broker Kafka**, pas de réplication (5.1).
- **Airflow en SQLite / SequentialExecutor** (5.13).
- **Partage des partitions fait à la main** (5.11) : il repose sur les noms des conteneurs de docker compose et ne marcherait pas tel quel ailleurs. Piste : un vrai cluster Spark, ou un consommateur Kafka classique avec groupe de consommateurs pour la partie la plus simple.
- **Référence d'anomalie** : une valeur en retard qui arrive après un test ne le refait pas.
- **Rétention** : `mesures` grossit sans fin (5 millions de documents par jour). Piste : TTL sur `mesures` après consolidation, le Parquet servant d'archive.
- **Sécurité** : pas d'authentification sur MongoDB, Kafka et l'API, et des identifiants Airflow par défaut. Acceptable sur un réseau Docker local, pas au-delà.

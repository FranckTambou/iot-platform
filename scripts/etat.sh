#!/usr/bin/env bash
# État de la plateforme : services, utilisateurs des conteneurs, topic Kafka, collections et index.
set -uo pipefail
cd "$(dirname "$0")/.."

echo "== Services"
docker compose ps --format "table {{.Service}}\t{{.State}}\t{{.Status}}"

echo
echo "== Utilisateur de chaque conteneur applicatif (docker inspect, puis id dans le conteneur)"
for s in service-producer service-spark service-airflow service-api; do
  for c in $(docker compose ps -q "$s"); do
    echo "   $s : User=$(docker inspect --format '{{.Config.User}}' "$c")  |  $(docker exec "$c" id)"
  done
done

echo
echo "== Topic Kafka"
docker compose exec -T service-kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic iot.mesures

echo
echo "== Collections MongoDB"
docker compose exec -T service-db mongosh iot --quiet --eval '
  for (const c of ["mesures", "agregats", "alertes", "dlq", "consolidations_quotidiennes"]) {
    print("   " + c.padEnd(28) + db[c].countDocuments());
  }
  print("   alertes actives / résolues : " + db.alertes.countDocuments({statut: "active"}) + " / "
        + db.alertes.countDocuments({statut: "resolue"}));
  print("index de agregats :");
  db.agregats.getIndexes().forEach(i => print("   " + i.name + " " + JSON.stringify(i.key) + (i.unique ? " unique" : "")));'

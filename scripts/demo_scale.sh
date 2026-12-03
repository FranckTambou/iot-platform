#!/usr/bin/env bash
# Partie 3.4 : passage à deux instances Spark avec la commande du sujet, sans rien déclarer.
# Chaque instance compte les autres (DNS de Docker) et lit la moitié des partitions : tous les
# messages d'un capteur restent dans la même instance. L'instance déjà en marche le voit en 10 s.
set -euo pipefail
cd "$(dirname "$0")/.."

mongo() { docker compose exec -T service-db mongosh iot --quiet --eval "$1"; }

echo "1) docker compose up -d --scale service-spark=2"
docker compose up -d --scale service-spark=2
sleep 45
for c in $(docker compose ps -q service-spark); do
  echo "   $(docker inspect --format '{{.Name}}' "$c") : $(docker logs "$c" 2>&1 | grep 'partitions lues' | tail -n1 | sed 's/.*: instance/instance/')"
done

echo "2) attente de 120 s, puis contrôle des fenêtres fermées pendant que les deux instances tournaient"
t0=$(date -u +%s)
sleep 120
mongo "
  const debut = Math.ceil(($t0 + 10) * 1000 / 10000) * 10000, fin = ($t0 + 30) * 1000;
  const r = db.agregats.aggregate([
    {\$match: {capteur_id: /^capteur-[0-9]+\$/, fenetre_debut: {\$gte: new Date(debut), \$lt: new Date(fin)}}},
    {\$group: {_id: null, fenetres: {\$sum: 1}, min: {\$min: '\$nb_mesures'}, max: {\$max: '\$nb_mesures'}}}
  ]).toArray()[0] || {fenetres: 0};
  const doubles = db.agregats.aggregate([
    {\$group: {_id: {c: '\$capteur_id', t: '\$type', f: '\$fenetre_debut'}, n: {\$sum: 1}}},
    {\$match: {n: {\$gt: 1}}}, {\$count: 'x'}]).toArray();
  print('   ' + r.fenetres + ' fenêtres (' + 30 * Math.ceil((fin - debut) / 10000) + ' attendues), de ' + r.min + ' à '
        + r.max + ' mesures (60 attendues), ' + (doubles.length ? doubles[0].x : 0) + ' clé en double');
"

echo "3) Pour revenir à une instance : docker compose up -d --scale service-spark=1"

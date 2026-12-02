#!/usr/bin/env bash
# Démonstration 3.3 (1) à (3) : arrêt brutal de Spark pendant l'ingestion, reprise par le checkpoint,
# puis ni perte ni doublon dans agregats.
set -euo pipefail
cd "$(dirname "$0")/.."

mongo() { docker compose exec -T service-db mongosh iot --quiet --eval "$1"; }

compter() {
  mongo '
    const n = db.agregats.countDocuments();
    const doubles = db.agregats.aggregate([
      {$group: {_id: {c: "$capteur_id", t: "$type", f: "$fenetre_debut"}, n: {$sum: 1}}},
      {$match: {n: {$gt: 1}}}, {$count: "x"}]).toArray();
    print("   " + n + " agrégats, " + (doubles.length ? doubles[0].x : 0) + " clé (capteur, type, fenêtre) en double");'
}

conteneur=$(docker compose ps -q service-spark | head -n1)
if [ -z "$conteneur" ]; then
  echo "service-spark ne tourne pas"
  exit 1
fi

echo "1) Avant l'arrêt"
compter

t_kill=$(date -u +%s)
echo "2) docker kill du conteneur Spark à $(date -u +%H:%M:%S) UTC ; le producteur continue d'envoyer"
docker kill "$conteneur" > /dev/null
sleep 30

echo "3) Redémarrage du conteneur (même volume de checkpoints)"
docker start "$conteneur" > /dev/null
sleep 15
docker logs --since 30s "$conteneur" 2>&1 | grep -E "reprise depuis le checkpoint|nouveau checkpoint" || true

echo "   attente de 75 s : Spark relit les messages arrivés pendant l'arrêt et les fenêtres se ferment"
sleep 75

echo "4) Après la reprise"
compter

echo "5) Fenêtres des 30 vrais couples qui commencent entre 60 s avant l'arrêt et 30 s après"
echo "   (2 mesures par seconde sur 30 s : 60 mesures attendues par fenêtre, 59 à 61 selon l'arrondi des envois)"
mongo "
  const debut = Math.ceil(($t_kill - 60) * 1000 / 10000) * 10000;
  const fin = ($t_kill + 30) * 1000;
  const attendues = 30 * Math.ceil((fin - debut) / 10000);
  const r = db.agregats.aggregate([
    {\$match: {capteur_id: /^capteur-[0-9]+\$/, fenetre_debut: {\$gte: new Date(debut), \$lt: new Date(fin)}}},
    {\$group: {_id: null, fenetres: {\$sum: 1}, min: {\$min: '\$nb_mesures'}, max: {\$max: '\$nb_mesures'}}}
  ]).toArray()[0] || {fenetres: 0};
  print('   ' + r.fenetres + ' fenêtres trouvées sur ' + attendues + ' attendues, de ' + r.min + ' à ' + r.max + ' mesures par fenêtre');
"

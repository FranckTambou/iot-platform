#!/usr/bin/env bash
# Question 4.2 : compare, pour la journée en cours, la moyenne du DAG batch et celle des fenêtres du streaming.
# Lance d'abord le DAG sur aujourd'hui (journée partielle : de minuit à maintenant).
set -euo pipefail
cd "$(dirname "$0")/.."

jour=$(date -u +%F)
echo "1) DAG de consolidation sur la journée du $jour"
docker compose exec -T service-airflow airflow dags backfill iot_consolidation_quotidienne \
  -s "${jour}T02:00:00+00:00" -e "${jour}T02:00:00+00:00" --reset-dagruns -y > /dev/null 2>&1 \
  || { echo "   le DAG a échoué, voir l'interface Airflow"; exit 1; }

echo "2) Moyenne batch (chaque mesure une fois) contre moyenne des fenêtres de 30 s"
docker compose exec -T service-db mongosh iot --quiet --eval "
  const jour = '$jour';
  const debut = new Date(jour + 'T00:00:00Z'), fin = new Date(debut.getTime() + 86400000);
  const pad = (x, n) => String(x).padEnd(n);
  const f = x => x.toFixed(4);
  print('   ' + pad('couple', 24) + pad('batch', 10) + pad('fenêtres', 10) + pad('pondérée', 10) + pad('mesures', 10) + 'mesures x fenêtres');
  let ecartSimple = 0, ecartPondere = 0, n = 0;
  db.consolidations_quotidiennes.find({date: jour, capteur_id: /^capteur-[0-9]+\$/}).sort({capteur_id: 1, type: 1}).forEach(c => {
    const a = db.agregats.aggregate([
      {\$match: {capteur_id: c.capteur_id, type: c.type, fenetre_debut: {\$gte: debut, \$lt: fin}}},
      {\$group: {_id: null, simple: {\$avg: '\$moyenne'}, somme: {\$sum: {\$multiply: ['\$moyenne', '\$nb_mesures']}},
                 n: {\$sum: '\$nb_mesures'}}}]).toArray()[0];
    if (!a) return;
    const pondere = a.somme / a.n;
    ecartSimple = Math.max(ecartSimple, Math.abs(c.moyenne - a.simple));
    ecartPondere = Math.max(ecartPondere, Math.abs(c.moyenne - pondere));
    if (n++ < 6) {
      print('   ' + pad(c.capteur_id + ' ' + c.type, 24) + pad(f(c.moyenne), 10) + pad(f(a.simple), 10) + pad(f(pondere), 10)
            + pad(c.nb_mesures, 10) + a.n);
    }
  });
  print('   ... ' + n + ' couples comparés');
  print('   écart maximal batch / moyenne simple des fenêtres : ' + f(ecartSimple));
  print('   écart maximal batch / moyenne des fenêtres pondérée par leur nombre de mesures : ' + f(ecartPondere));
"

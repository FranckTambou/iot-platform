#!/usr/bin/env bash
# Démonstration 4.2 : backfill de 3 jours lancé deux fois, puis comparaison des deux résultats
# (collection consolidations_quotidiennes et fichiers Parquet). Ils doivent être identiques.
set -euo pipefail
cd "$(dirname "$0")/.."

af() { docker compose exec -T service-airflow "$@"; }
d1=$(date -u -d "3 days ago" +%F)
d3=$(date -u -d "1 day ago" +%F)
tmp=$(mktemp -d)

echo "1) Historique de mesures pour les journées $d1 à $d3"
af python /opt/airflow/scripts/seed_historique.py --jours 3

for passage in 1 2; do
  echo "2.$passage) airflow dags backfill du $d1 au $d3, passage $passage"
  if ! af airflow dags backfill iot_consolidation_quotidienne \
      -s "${d1}T02:00:00+00:00" -e "${d3}T02:00:00+00:00" --reset-dagruns -y > "$tmp/backfill_$passage.log" 2>&1; then
    tail -n 60 "$tmp/backfill_$passage.log"
    exit 1
  fi
  af python - "$d1" "$d3" < scripts/empreinte_consolidations.py | tee "$tmp/empreinte_$passage.txt"
done

echo "3) Comparaison des deux passages"
if diff "$tmp/empreinte_1.txt" "$tmp/empreinte_2.txt" > /dev/null; then
  echo "   identiques : même contenu en base, un seul fichier Parquet par jour, le backfill est idempotent"
else
  diff "$tmp/empreinte_1.txt" "$tmp/empreinte_2.txt"
  exit 1
fi

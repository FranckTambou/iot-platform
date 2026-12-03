#!/usr/bin/env bash
# Attend que la plateforme soit prête : API et Airflow en bonne santé, premiers agrégats écrits,
# healthchecks du producteur et de Spark au vert.
set -uo pipefail
cd "$(dirname "$0")/.."

nb_agregats() {
  docker compose exec -T service-db mongosh iot --quiet --eval 'db.agregats.countDocuments()' 2>/dev/null || echo 0
}

attendre() {
  local nom=$1 limite=$2 debut
  shift 2
  debut=$(date +%s)
  until "$@" > /dev/null 2>&1; do
    if [ $(( $(date +%s) - debut )) -ge "$limite" ]; then
      echo "   $nom : toujours pas prêt après ${limite} s"
      return 1
    fi
    sleep 5
  done
  echo "   $nom : prêt après $(( $(date +%s) - debut )) s"
}

agregats_presents() { [ "$(nb_agregats)" -gt 0 ]; }

# tous les conteneurs du service sont « healthy » (il peut y en avoir plusieurs avec --scale)
sain() {
  local ids
  ids=$(docker compose ps -q "$1")
  [ -n "$ids" ] || return 1
  for c in $ids; do
    [ "$(docker inspect --format '{{.State.Health.Status}}' "$c")" = "healthy" ] || return 1
  done
}

attendre "API" 600 curl -sf http://localhost:3001/health
attendre "Airflow" 600 curl -sf http://localhost:8080/health
attendre "premiers agrégats" 600 agregats_presents
attendre "healthcheck du producteur" 300 sain service-producer
attendre "healthcheck de Spark" 300 sain service-spark

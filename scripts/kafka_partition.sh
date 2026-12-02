#!/usr/bin/env bash
# Consommation témoin d'une partition : les clés (capteur_id) lues dans une partition sont toujours les mêmes.
# Usage : scripts/kafka_partition.sh [partition, 0 par défaut] [nombre de messages, 12 par défaut]
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose exec -T service-kafka kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic iot.mesures --partition "${1:-0}" --offset latest --max-messages "${2:-12}" \
  --property print.key=true --property print.partition=true --property key.separator=" | "

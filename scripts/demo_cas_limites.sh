#!/usr/bin/env bash
# Démonstration 2.2 et 3.3 (4) : injecte les cas limites puis vérifie dans MongoDB ce qu'ils sont devenus.
# La trace est gardée dans tests/trace_inject_edge_cases.log (livrable demandé).
set -euo pipefail
cd "$(dirname "$0")/.."

# image construite avant, pour que la trace ne contienne que la sortie du script
docker compose --profile outils build --quiet service-injecteur
docker compose run --rm --no-deps service-injecteur | tee tests/trace_inject_edge_cases.log

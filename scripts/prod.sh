#!/usr/bin/env bash
# Usage : ./scripts/prod.sh producteur.py --duree 60
#         ./scripts/prod.sh test_rafale.py CTEST 7
#         ./scripts/prod.sh test_montant.py C0001 50000
cd "$(dirname "$0")/.." && docker compose --profile producteur run --rm producteur python "$@"

#!/usr/bin/env bash
# =============================================================================
# 04_ejecutar_generador.sh: Ejecuta el generador de transacciones (local o
# Cloud Shell). Requiere: pip install -r src/generador/requirements.txt
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/00_variables.sh"

python "$(dirname "$0")/../src/generador/generador.py" \
  --project_id "${PROJECT_ID}" \
  --topic "${TOPIC_TRANSACCIONES}" \
  --tps 5 \
  --tasa_fraude 0.03

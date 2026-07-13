#!/usr/bin/env bash
# =============================================================================
# 03_desplegar_funcion.sh: Despliega la Cloud Function de alertas (2ª gen)
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/00_variables.sh"

gcloud functions deploy procesar-alerta-fraude \
  --gen2 \
  --region "${REGION}" \
  --runtime python312 \
  --source "$(dirname "$0")/../src/funcion_alertas" \
  --entry-point procesar_alerta \
  --trigger-topic "${TOPIC_ALERTAS}" \
  --set-env-vars "GCP_PROJECT_ID=${PROJECT_ID},BQ_DATASET=${DATASET}" \
  --memory 256Mi

echo ">> Cloud Function desplegada."

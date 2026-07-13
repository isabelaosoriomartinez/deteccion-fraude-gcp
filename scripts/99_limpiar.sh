#!/usr/bin/env bash
# =============================================================================
# 99_limpiar.sh: Detiene y elimina TODOS los recursos para no gastar créditos
# =============================================================================
set -uo pipefail
source "$(dirname "$0")/00_variables.sh"

echo ">> Cancelando jobs de Dataflow activos..."
for JOB in $(gcloud dataflow jobs list --region "${REGION}" --status=active --format="value(id)"); do
  gcloud dataflow jobs cancel "${JOB}" --region "${REGION}"
done

echo ">> Eliminando Cloud Function..."
gcloud functions delete procesar-alerta-fraude --gen2 --region "${REGION}" --quiet || true

echo ">> Eliminando tópicos Pub/Sub..."
gcloud pubsub topics delete "${TOPIC_TRANSACCIONES}" --quiet || true
gcloud pubsub topics delete "${TOPIC_ALERTAS}" --quiet || true

echo ">> Eliminando bucket de staging..."
gcloud storage rm -r "gs://${BUCKET}" --quiet || true

# El dataset se conserva por defecto (datos para el dashboard).
# Descomenta para eliminarlo también:
# bq rm -r -f -d "${PROJECT_ID}:${DATASET}"

echo ">> Limpieza completada."

#!/usr/bin/env bash
# =============================================================================
# 02_desplegar_pipeline.sh: Lanza el pipeline de streaming en Dataflow
# Requiere: pip install -r src/pipeline/requirements.txt
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/00_variables.sh"

python "$(dirname "$0")/../src/pipeline/pipeline_fraude.py" \
  --project_id "${PROJECT_ID}" \
  --topic_entrada "${TOPIC_TRANSACCIONES}" \
  --topic_alertas "${TOPIC_ALERTAS}" \
  --dataset "${DATASET}" \
  --runner DataflowRunner \
  --project "${PROJECT_ID}" \
  --region "${REGION}" \
  --temp_location "gs://${BUCKET}/temp" \
  --staging_location "gs://${BUCKET}/staging" \
  --job_name "deteccion-fraude-streaming" \
  --max_num_workers 2 \
  --streaming

echo ">> Pipeline lanzado. Revisa la consola de Dataflow."

#!/usr/bin/env bash
# =============================================================================
# 01_configurar_proyecto.sh: Habilita APIs y crea la infraestructura base
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/00_variables.sh"

echo ">> Habilitando APIs..."
gcloud services enable \
  pubsub.googleapis.com \
  dataflow.googleapis.com \
  bigquery.googleapis.com \
  cloudfunctions.googleapis.com \
  run.googleapis.com \
  cloudbuild.googleapis.com \
  eventarc.googleapis.com \
  storage.googleapis.com

echo ">> Creando tópicos Pub/Sub..."
gcloud pubsub topics create "${TOPIC_TRANSACCIONES}" || true
gcloud pubsub topics create "${TOPIC_ALERTAS}" || true

echo ">> Creando bucket de staging para Dataflow..."
gcloud storage buckets create "gs://${BUCKET}" --location="${REGION}" || true

echo ">> Creando dataset y tablas de BigQuery..."
bq query --use_legacy_sql=false --location="${REGION}" < "$(dirname "$0")/../sql/01_esquema.sql"

echo ">> Generando histórico sintético y entrenando modelo BQML..."
bq query --use_legacy_sql=false --location="${REGION}" < "$(dirname "$0")/../sql/02_datos_historicos.sql"
bq query --use_legacy_sql=false --location="${REGION}" < "$(dirname "$0")/../sql/03_modelo_bqml.sql"

echo ">> Infraestructura lista."

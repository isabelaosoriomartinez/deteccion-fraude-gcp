#!/usr/bin/env bash
# =============================================================================
# 00_variables.sh: Variables compartidas. EDITA PROJECT_ID antes de empezar.
# Cargar con:  source scripts/00_variables.sh
# =============================================================================

export PROJECT_ID="mi-proyecto-gcp"          # <-- CAMBIAR por tu project id
export REGION="us-central1"
export BUCKET="${PROJECT_ID}-fraude-dataflow"
export TOPIC_TRANSACCIONES="transacciones-stream"
export TOPIC_ALERTAS="alertas-fraude"
export DATASET="fraude"

gcloud config set project "${PROJECT_ID}"

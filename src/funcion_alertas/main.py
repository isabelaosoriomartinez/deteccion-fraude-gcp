"""
Cloud Function (2ª gen) activada por el tópico Pub/Sub `alertas-fraude`.

Por cada alerta recibida:
  1. Registra la alerta en la tabla BigQuery `fraude.alertas`.
  2. Escribe un log estructurado con severidad WARNING (visible en Cloud Logging,
     donde puede conectarse una política de alertas de Cloud Monitoring
     para notificar por correo/SMS/Slack).

Despliegue: ver scripts/03_desplegar_funcion.sh
"""

import base64
import json
import logging
import os
import uuid
from datetime import datetime, timezone

import functions_framework
from google.cloud import bigquery

PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
DATASET = os.environ.get("BQ_DATASET", "fraude")
TABLA_ALERTAS = f"{PROJECT_ID}.{DATASET}.alertas"

cliente_bq = bigquery.Client()


@functions_framework.cloud_event
def procesar_alerta(cloud_event):
    """Punto de entrada: evento CloudEvent de Pub/Sub."""
    datos = base64.b64decode(cloud_event.data["message"]["data"]).decode("utf-8")
    alerta = json.loads(datos)

    fila = {
        "id_alerta": str(uuid.uuid4()),
        "id_transaccion": alerta.get("id_transaccion"),
        "id_tarjeta": alerta.get("id_tarjeta"),
        "monto": alerta.get("monto"),
        "razones": alerta.get("razones"),
        "origen": alerta.get("origen", "DESCONOCIDO"),
        "timestamp_transaccion": alerta.get("timestamp"),
        "timestamp_alerta": datetime.now(timezone.utc).isoformat(),
    }

    errores = cliente_bq.insert_rows_json(TABLA_ALERTAS, [fila])
    if errores:
        logging.error("Error insertando alerta en BigQuery: %s", errores)
        raise RuntimeError(str(errores))

    # Log estructurado -> puede dispararse una notificación con Cloud Monitoring
    logging.warning(
        json.dumps(
            {
                "mensaje": "ALERTA DE FRAUDE",
                "id_tarjeta": fila["id_tarjeta"],
                "razones": fila["razones"],
                "origen": fila["origen"],
            },
            ensure_ascii=False,
        )
    )

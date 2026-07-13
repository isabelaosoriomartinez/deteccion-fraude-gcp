"""
Pipeline de streaming en Dataflow (Apache Beam) para detección de fraude.

Flujo:
  1. Lee mensajes JSON del tópico Pub/Sub `transacciones-stream`.
  2. Parsea y valida; los mensajes corruptos van a la tabla de errores (dead letter).
  3. Aplica reglas de detección de fraude por transacción.
  4. Detecta ráfagas: N+ transacciones de la misma tarjeta en ventanas de 5 min.
  5. Escribe TODAS las transacciones en BigQuery `fraude.transacciones`.
  6. Publica las sospechosas al tópico `alertas-fraude` (activa la Cloud Function).

Ejecución en Dataflow (ver scripts/02_desplegar_pipeline.sh):
    python pipeline_fraude.py \
        --project_id MI_PROYECTO \
        --runner DataflowRunner \
        --region us-central1 \
        --temp_location gs://MI_BUCKET/temp \
        --staging_location gs://MI_BUCKET/staging \
        --streaming
"""

import argparse
import json
import logging
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms import window

# --- Parámetros de las reglas -----------------------------------------------

UMBRAL_MONTO_ELEVADO = 10000.0      # MXN
UMBRAL_MONTO_MADRUGADA = 3000.0     # MXN entre 00:00 y 05:59 hora local
UMBRAL_RAFAGA = 4                   # transacciones por tarjeta en 5 minutos
OFFSET_HORARIO_MX = -6              # UTC-6 (CDMX)

ESQUEMA_TRANSACCIONES = (
    "id_transaccion:STRING, id_tarjeta:STRING, monto:FLOAT64, moneda:STRING, "
    "comercio:STRING, categoria:STRING, pais:STRING, pais_origen_tarjeta:STRING, "
    "ciudad:STRING, timestamp:TIMESTAMP, es_sospechosa:BOOLEAN, razones:STRING, "
    "fecha_proceso:TIMESTAMP"
)

ESQUEMA_ERRORES = "mensaje_crudo:STRING, error:STRING, fecha_proceso:TIMESTAMP"


class ParsearMensaje(beam.DoFn):
    """Decodifica el JSON. Los mensajes inválidos salen por la rama de errores."""

    SALIDA_ERRORES = "errores"
    CAMPOS_REQUERIDOS = ("id_transaccion", "id_tarjeta", "monto", "timestamp")

    def process(self, elemento: bytes):
        try:
            t = json.loads(elemento.decode("utf-8"))
            for campo in self.CAMPOS_REQUERIDOS:
                if campo not in t:
                    raise ValueError(f"Falta el campo requerido: {campo}")
            t["monto"] = float(t["monto"])
            yield t
        except Exception as e:  # dead letter
            yield beam.pvalue.TaggedOutput(
                self.SALIDA_ERRORES,
                {
                    "mensaje_crudo": elemento.decode("utf-8", errors="replace")[:2000],
                    "error": str(e),
                    "fecha_proceso": datetime.now(timezone.utc).isoformat(),
                },
            )


class DetectarFraude(beam.DoFn):
    """Aplica reglas de negocio por transacción y marca las sospechosas."""

    def process(self, t: dict):
        razones = []

        if t["monto"] >= UMBRAL_MONTO_ELEVADO:
            razones.append("MONTO_ELEVADO")

        if t.get("pais") and t.get("pais_origen_tarjeta") and t["pais"] != t["pais_origen_tarjeta"]:
            razones.append("PAIS_DISTINTO_AL_DE_LA_TARJETA")

        try:
            hora_utc = int(t["timestamp"][11:13])
            hora_local = (hora_utc + OFFSET_HORARIO_MX) % 24
            if 0 <= hora_local < 6 and t["monto"] >= UMBRAL_MONTO_MADRUGADA:
                razones.append("MONTO_ALTO_EN_MADRUGADA")
        except (ValueError, IndexError):
            pass

        t["es_sospechosa"] = bool(razones)
        t["razones"] = ",".join(razones)
        t["fecha_proceso"] = datetime.now(timezone.utc).isoformat()
        yield t


def formatear_alerta_rafaga(elemento) -> bytes:
    """(id_tarjeta, n_transacciones) -> mensaje de alerta JSON."""
    id_tarjeta, conteo = elemento
    alerta = {
        "id_transaccion": None,
        "id_tarjeta": id_tarjeta,
        "monto": None,
        "razones": f"RAFAGA_{conteo}_TRANSACCIONES_EN_5_MIN",
        "origen": "VENTANA_FRECUENCIA",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return json.dumps(alerta).encode("utf-8")


def formatear_alerta_reglas(t: dict) -> bytes:
    alerta = {
        "id_transaccion": t["id_transaccion"],
        "id_tarjeta": t["id_tarjeta"],
        "monto": t["monto"],
        "razones": t["razones"],
        "origen": "REGLAS_STREAMING",
        "timestamp": t["timestamp"],
    }
    return json.dumps(alerta).encode("utf-8")


def ejecutar() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--project_id", required=True)
    parser.add_argument("--topic_entrada", default="transacciones-stream")
    parser.add_argument("--topic_alertas", default="alertas-fraude")
    parser.add_argument("--dataset", default="fraude")
    args, beam_args = parser.parse_known_args()

    opciones = PipelineOptions(beam_args, save_main_session=True)
    opciones.view_as(StandardOptions).streaming = True

    topic_entrada = f"projects/{args.project_id}/topics/{args.topic_entrada}"
    topic_alertas = f"projects/{args.project_id}/topics/{args.topic_alertas}"
    tabla_transacciones = f"{args.project_id}:{args.dataset}.transacciones"
    tabla_errores = f"{args.project_id}:{args.dataset}.transacciones_error"

    with beam.Pipeline(options=opciones) as p:
        # 1) Ingesta y parseo con dead letter
        resultados = (
            p
            | "LeerPubSub" >> beam.io.ReadFromPubSub(topic=topic_entrada)
            | "Parsear" >> beam.ParDo(ParsearMensaje()).with_outputs(
                ParsearMensaje.SALIDA_ERRORES, main="validas"
            )
        )
        validas = resultados.validas
        errores = resultados.errores

        # 2) Reglas de detección por transacción
        evaluadas = validas | "DetectarFraude" >> beam.ParDo(DetectarFraude())

        # 3) Todas las transacciones -> BigQuery
        evaluadas | "EscribirTransaccionesBQ" >> beam.io.WriteToBigQuery(
            tabla_transacciones,
            schema=ESQUEMA_TRANSACCIONES,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        )

        # 4) Errores -> tabla dead letter
        errores | "EscribirErroresBQ" >> beam.io.WriteToBigQuery(
            tabla_errores,
            schema=ESQUEMA_ERRORES,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        )

        # 5) Sospechosas por reglas -> Pub/Sub alertas
        (
            evaluadas
            | "FiltrarSospechosas" >> beam.Filter(lambda t: t["es_sospechosa"])
            | "FormatearAlertaReglas" >> beam.Map(formatear_alerta_reglas)
            | "PublicarAlertasReglas" >> beam.io.WriteToPubSub(topic=topic_alertas)
        )

        # 6) Detección de ráfagas por tarjeta (ventanas deslizantes de 5 min cada 1 min)
        (
            evaluadas
            | "ClavePorTarjeta" >> beam.Map(lambda t: (t["id_tarjeta"], 1))
            | "VentanaDeslizante" >> beam.WindowInto(window.SlidingWindows(300, 60))
            | "ContarPorTarjeta" >> beam.CombinePerKey(sum)
            | "FiltrarRafagas" >> beam.Filter(lambda kv: kv[1] >= UMBRAL_RAFAGA)
            | "FormatearAlertaRafaga" >> beam.Map(formatear_alerta_rafaga)
            | "PublicarAlertasRafaga" >> beam.io.WriteToPubSub(topic=topic_alertas)
        )


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    ejecutar()

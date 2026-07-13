"""
Generador de transacciones simuladas de tarjeta de crédito.

Publica eventos JSON al tópico de Pub/Sub `transacciones-stream`.
Una fracción configurable de las transacciones se genera con patrones
de fraude (montos elevados, país distinto al de la tarjeta, ráfagas
de compras con la misma tarjeta).

Uso:
    python generador.py --project_id MI_PROYECTO --topic transacciones-stream \
        --tps 5 --tasa_fraude 0.03
"""

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from google.cloud import pubsub_v1

# --- Catálogos de datos sintéticos -----------------------------------------

COMERCIOS = [
    ("Supermercado La Comer", "abarrotes"),
    ("Amazon MX", "ecommerce"),
    ("Uber", "transporte"),
    ("Cinepolis", "entretenimiento"),
    ("Farmacia Guadalajara", "salud"),
    ("Liverpool", "departamental"),
    ("Pemex", "gasolina"),
    ("Rappi", "delivery"),
    ("Starbucks", "restaurantes"),
    ("Best Buy", "electronica"),
]

CIUDADES_MX = ["CDMX", "Guadalajara", "Monterrey", "Puebla", "Merida", "Tijuana"]
PAISES_EXTRANJEROS = ["US", "BR", "CO", "ES", "CN", "RU", "NG"]


def crear_pool_tarjetas(n: int = 200) -> list:
    """Crea un pool de tarjetas; el 95% son emitidas en México."""
    tarjetas = []
    for _ in range(n):
        tarjetas.append({
            "id_tarjeta": f"tarj-{uuid.uuid4().hex[:12]}",
            "pais_origen_tarjeta": "MX" if random.random() < 0.95 else random.choice(PAISES_EXTRANJEROS),
        })
    return tarjetas


def transaccion_normal(tarjeta: dict) -> dict:
    comercio, categoria = random.choice(COMERCIOS)
    return {
        "id_transaccion": str(uuid.uuid4()),
        "id_tarjeta": tarjeta["id_tarjeta"],
        "pais_origen_tarjeta": tarjeta["pais_origen_tarjeta"],
        "monto": round(random.lognormvariate(5.5, 1.0), 2),  # mediana ~ $245 MXN
        "moneda": "MXN",
        "comercio": comercio,
        "categoria": categoria,
        "pais": tarjeta["pais_origen_tarjeta"],
        "ciudad": random.choice(CIUDADES_MX),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def inyectar_fraude(transaccion: dict) -> dict:
    """Convierte una transacción normal en una con patrón de fraude."""
    patron = random.choice(["monto_elevado", "pais_distinto", "madrugada"])
    if patron == "monto_elevado":
        transaccion["monto"] = round(random.uniform(15000, 80000), 2)
    elif patron == "pais_distinto":
        transaccion["pais"] = random.choice(PAISES_EXTRANJEROS)
        transaccion["ciudad"] = "Desconocida"
        transaccion["monto"] = round(random.uniform(3000, 25000), 2)
    elif patron == "madrugada":
        # El pipeline detecta montos altos en horario inusual (00:00-05:00 UTC-6)
        transaccion["monto"] = round(random.uniform(5000, 20000), 2)
    return transaccion


def main() -> None:
    parser = argparse.ArgumentParser(description="Generador de transacciones")
    parser.add_argument("--project_id", required=True)
    parser.add_argument("--topic", default="transacciones-stream")
    parser.add_argument("--tps", type=float, default=5.0, help="Transacciones por segundo")
    parser.add_argument("--tasa_fraude", type=float, default=0.03)
    parser.add_argument("--duracion_seg", type=int, default=0, help="0 = infinito")
    args = parser.parse_args()

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(args.project_id, args.topic)
    tarjetas = crear_pool_tarjetas()

    print(f"Publicando a {topic_path} a ~{args.tps} TPS (Ctrl+C para detener)")
    inicio = time.time()
    contador = 0
    try:
        while True:
            tarjeta = random.choice(tarjetas)
            t = transaccion_normal(tarjeta)
            if random.random() < args.tasa_fraude:
                t = inyectar_fraude(t)
                # Ráfaga: misma tarjeta varias veces (patrón de prueba de tarjeta robada)
                if random.random() < 0.3:
                    for _ in range(random.randint(4, 7)):
                        rafaga = transaccion_normal(tarjeta)
                        rafaga["monto"] = round(random.uniform(50, 500), 2)
                        publisher.publish(topic_path, json.dumps(rafaga).encode("utf-8"))
                        contador += 1

            publisher.publish(topic_path, json.dumps(t).encode("utf-8"))
            contador += 1
            if contador % 50 == 0:
                print(f"  {contador} transacciones publicadas")
            if args.duracion_seg and (time.time() - inicio) > args.duracion_seg:
                break
            time.sleep(1.0 / args.tps)
    except KeyboardInterrupt:
        pass
    print(f"Total publicadas: {contador}")


if __name__ == "__main__":
    main()

# Detección de Fraude en Transacciones en Tiempo Real con GCP

**Proyecto Final: Especialización en Ingeniería de Datos e IA con Google Cloud Platform**

**Autora:** Isabela Osorio
**Fecha:** Julio 2026

---

## 1. Problemática

Las instituciones financieras y las fintech en Latinoamérica procesan millones de transacciones de tarjeta al día. El fraude con tarjetas (clonación, robo de credenciales, pruebas de tarjetas robadas) genera pérdidas millonarias y, en la mayoría de las organizaciones medianas, se detecta **horas o días después** de ocurrido, porque el análisis se realiza en procesos batch nocturnos sobre el corte del día anterior.

Este desfase tiene tres consecuencias directas:

- **Pérdida económica:** cuando el fraude se detecta, el defraudador ya realizó múltiples cargos y el contracargo (chargeback) lo absorbe el negocio.
- **Pérdida de confianza:** el cliente se entera del fraude antes que el banco, lo que deteriora la relación y aumenta la rotación.
- **Carga operativa:** los analistas revisan manualmente reportes del día anterior, cuando la evidencia ya es fría.

**El proceso a automatizar** es la evaluación de cada transacción **en el momento en que ocurre** (segundos, no horas), marcando las sospechosas, generando alertas inmediatas para el equipo antifraude y alimentando un tablero de monitoreo en vivo. Adicionalmente, un modelo de machine learning complementa las reglas de negocio para detectar patrones que las reglas fijas no capturan.

---

## 2. Arquitectura de solución

![Arquitectura de la solución](docs/img/arquitectura.png)

> Diagrama editable disponible en [`docs/arquitectura.drawio`](docs/arquitectura.drawio) (abrir con [app.diagrams.net](https://app.diagrams.net/)).

La solución implementa el patrón de **arquitectura de streaming orientada a eventos**: los productores publican eventos a un bus de mensajería desacoplado, un motor de procesamiento los evalúa en vuelo y los resultados se materializan en un almacén analítico y en un canal de alertas de baja latencia.

---

## 3. Componentes y justificación

| # | Servicio GCP | Rol en la solución | Justificación de la elección |
|---|--------------|--------------------|------------------------------|
| 1 | **Cloud Run** | Ejecuta el generador de transacciones simuladas (en producción sería el gateway de pagos). | Serverless y basado en contenedores: escala a cero cuando no se usa (no gasta créditos) y no requiere administrar servidores. Ideal para un productor de eventos intermitente. |
| 2 | **Pub/Sub** (`transacciones-stream`) | Bus de ingesta: recibe cada transacción como evento JSON. | Mensajería serverless con entrega *at-least-once* y escalamiento automático a millones de mensajes/seg. **Desacopla** productores de consumidores: si el pipeline se detiene, los mensajes se retienen hasta 7 días sin pérdida. |
| 3 | **Dataflow** (Apache Beam) | Motor de procesamiento en streaming: valida, aplica reglas de fraude y ventanas deslizantes de 5 min para detectar ráfagas por tarjeta. | Es el servicio administrado de GCP para procesamiento **streaming y batch con el mismo código** (modelo Beam). Autoescala workers, garantiza *exactly-once* hacia BigQuery y maneja el estado de las ventanas temporales, algo inviable con funciones sueltas. |
| 4 | **BigQuery** | Almacén **analítico**: recibe todas las transacciones evaluadas (tabla particionada por día y clusterizada por tarjeta), las alertas y los mensajes inválidos (dead letter). | Data warehouse serverless orientado a columnas: consultas de agregación sobre millones de filas en segundos. Se usa **exclusivamente para analítica**: nunca como base transaccional; la operación transaccional del negocio viviría en Cloud SQL/Spanner. El particionamiento y clustering minimizan el costo por byte escaneado. |
| 5 | **BigQuery ML** | Modelo de regresión logística entrenado con histórico etiquetado; hace scoring de las transacciones que las reglas dejan pasar. | Permite entrenar y servir ML **con SQL, sin mover los datos** fuera del warehouse ni administrar infraestructura de ML. La regresión logística es interpretable (clave en fraude: hay que explicar por qué se bloqueó un cargo). |
| 6 | **Pub/Sub** (`alertas-fraude`) | Canal de alertas: recibe solo las transacciones sospechosas. | Separar el canal de alertas del de ingesta permite escalar y suscribir consumidores independientes (función de notificación, SIEM, etc.). |
| 7 | **Cloud Functions** (2ª gen) | Consumidor orientado a eventos: por cada alerta, la registra en BigQuery y emite un log estructurado que puede conectarse a Cloud Monitoring para notificar (correo/SMS/Slack). | Modelo *event-driven* puro: se ejecuta solo cuando llega una alerta y se factura por invocación. Para lógica puntual de reacción a eventos es más simple y barato que un servicio siempre encendido. |
| 8 | **Cloud Storage** | Staging y archivos temporales de Dataflow; archivado de datos crudos. | Almacenamiento de objetos de bajo costo, requisito operativo de Dataflow y capa natural de data lake para retención histórica. |
| 9 | **Looker Studio** | Dashboard de monitoreo: KPIs del día, serie de tiempo de alertas, razones de fraude y tarjetas comprometidas. | Herramienta de visualización gratuita de Google con conector nativo a BigQuery; permite compartir el tablero con el equipo antifraude sin licencias. |

**Decisiones de diseño destacables**

- **Dead-letter queue:** los mensajes corruptos no tumban el pipeline; se capturan en `fraude.transacciones_error` para su análisis (calidad de datos).
- **Detección híbrida (reglas + ML):** las reglas dan respuesta inmediata e interpretable; el modelo BQML encuentra patrones nuevos. Es el enfoque estándar de la industria antifraude.
- **Particionamiento y clustering en BigQuery:** control de costos desde el diseño, no como parche posterior.
- **Todo serverless:** ningún componente requiere administrar máquinas; el costo tiende a cero cuando el sistema está apagado.

---

## 4. Flujo de datos

1. **Generación:** el simulador en Cloud Run publica transacciones JSON (id, tarjeta, monto, comercio, país, timestamp) al tópico `transacciones-stream`. Aproximadamente 3% incluye patrones de fraude: montos atípicos, país distinto al de emisión de la tarjeta y ráfagas de compras.
2. **Ingesta:** Pub/Sub retiene y entrega cada mensaje a la suscripción del pipeline. Si el pipeline está caído, los mensajes no se pierden.
3. **Validación y procesamiento:** Dataflow parsea cada mensaje. Los inválidos se derivan a la tabla dead-letter. Los válidos pasan por las reglas de detección: monto ≥ $10,000 MXN, país de la compra distinto al país de la tarjeta, y monto alto en madrugada (00:00–06:00 hora CDMX).
4. **Detección de ráfagas:** en paralelo, una rama del pipeline agrupa por tarjeta en **ventanas deslizantes de 5 minutos (cada 1 min)**; 4 o más transacciones de la misma tarjeta en la ventana generan alerta (patrón típico de prueba de tarjeta robada).
5. **Persistencia analítica:** todas las transacciones evaluadas (sospechosas o no) se insertan por streaming en `fraude.transacciones`.
6. **Alertamiento:** las sospechosas se publican al tópico `alertas-fraude`; cada mensaje activa la Cloud Function `procesar-alerta-fraude`, que inserta la alerta en `fraude.alertas` y emite un log WARNING estructurado (integrable con Cloud Monitoring para notificación).
7. **Scoring con ML:** el modelo `fraude.modelo_fraude` (regresión logística con `auto_class_weights` por el desbalance de clases) se entrena con un histórico etiquetado y evalúa periódicamente las transacciones que las reglas dejaron pasar, alertando cuando la probabilidad de fraude supera 0.80.
8. **Explotación:** Looker Studio consulta BigQuery y presenta el tablero en vivo: % de transacciones sospechosas, monto en riesgo, distribución de razones de alerta y top de tarjetas comprometidas.

---

## 5. Estructura del repositorio

```
├── README.md                        # Este documento
├── docs/
│   ├── arquitectura.drawio          # Diagrama editable (app.diagrams.net)
│   └── img/arquitectura.png         # Diagrama de arquitectura
├── src/
│   ├── generador/generador.py       # Simulador de transacciones → Pub/Sub
│   ├── pipeline/pipeline_fraude.py  # Pipeline Apache Beam / Dataflow
│   └── funcion_alertas/main.py      # Cloud Function de alertas
├── sql/
│   ├── 01_esquema.sql               # Dataset y tablas (particionadas/clusterizadas)
│   ├── 02_datos_historicos.sql      # Histórico sintético etiquetado
│   ├── 03_modelo_bqml.sql           # Entrenamiento y evaluación BQML
│   ├── 04_prediccion_bqml.sql       # Scoring de transacciones recientes
│   └── 05_consultas_dashboard.sql   # Consultas base del dashboard
└── scripts/
    ├── 00_variables.sh              # Variables del proyecto (editar PROJECT_ID)
    ├── 01_configurar_proyecto.sh    # APIs, tópicos, bucket, BigQuery, BQML
    ├── 02_desplegar_pipeline.sh     # Lanza el job de Dataflow
    ├── 03_desplegar_funcion.sh      # Despliega la Cloud Function
    ├── 04_ejecutar_generador.sh     # Ejecuta el simulador
    └── 99_limpiar.sh                # Elimina recursos (protege tus créditos)
```

---

## 6. Guía de despliegue

Requisitos: proyecto GCP con facturación habilitada, `gcloud` y Python 3.10+ (o usar **Cloud Shell**, que ya trae todo).

```bash
# 1. Editar scripts/00_variables.sh con tu PROJECT_ID

# 2. Crear infraestructura (APIs, tópicos, bucket, tablas y modelo BQML)
bash scripts/01_configurar_proyecto.sh

# 3. Lanzar el pipeline de Dataflow
pip install -r src/pipeline/requirements.txt
bash scripts/02_desplegar_pipeline.sh

# 4. Desplegar la Cloud Function de alertas
bash scripts/03_desplegar_funcion.sh

# 5. Iniciar el generador de transacciones
pip install -r src/generador/requirements.txt
bash scripts/04_ejecutar_generador.sh
```

En 2–3 minutos las transacciones aparecen en `fraude.transacciones` y las alertas en `fraude.alertas`. El dashboard se crea en Looker Studio conectando el dataset `fraude` (consultas listas en `sql/05_consultas_dashboard.sql`).

**Al terminar la demo:**

```bash
bash scripts/99_limpiar.sh   # cancela Dataflow y elimina recursos facturables
```

---

## 7. Costos estimados de la demo

| Servicio | Costo aproximado |
|----------|------------------|
| Dataflow (1–2 workers, por hora encendido) | ~$0.30–0.60 USD/hora |
| Pub/Sub, Cloud Functions, Cloud Run | Centavos (capa gratuita cubre la demo) |
| BigQuery (almacenamiento + consultas demo) | < $1 USD |
| Looker Studio | Gratuito |

El componente a vigilar es **Dataflow**: el job de streaming factura mientras está activo. Ejecutar la demo, capturar evidencia y correr `99_limpiar.sh`.

---

## 8. Mejoras futuras

- Sustituir la regresión logística por `BOOSTED_TREE_CLASSIFIER` en BQML o un modelo en **Vertex AI** con predicción en línea desde el propio pipeline.
- Notificaciones reales (correo/Slack) mediante una política de alertas de **Cloud Monitoring** sobre los logs de la función.
- Gobierno de datos con **Dataplex** y linaje con **Data Catalog**.
- Orquestar el reentrenamiento periódico del modelo con **Cloud Composer** o consultas programadas de BigQuery.
- Enriquecimiento con geolocalización para calcular "velocidad imposible" entre dos compras (misma tarjeta en dos países en minutos).

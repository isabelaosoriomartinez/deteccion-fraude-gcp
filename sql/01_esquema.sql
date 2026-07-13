-- =============================================================================
-- 01_esquema.sql: Creación del dataset y tablas analíticas
-- Ejecutar: bq query --use_legacy_sql=false < sql/01_esquema.sql
-- (o pegar en la consola de BigQuery, reemplazando MI_PROYECTO)
-- =============================================================================

-- Dataset analítico
CREATE SCHEMA IF NOT EXISTS `fraude`
OPTIONS (
  description = 'Detección de fraude en transacciones de tarjeta en tiempo real',
  location = 'us-central1'
);

-- Tabla principal: todas las transacciones procesadas por Dataflow.
-- Particionada por día (reduce costo de escaneo) y clusterizada por tarjeta
-- (acelera las consultas por tarjeta, el patrón de acceso más común).
CREATE TABLE IF NOT EXISTS `fraude.transacciones` (
  id_transaccion       STRING    NOT NULL,
  id_tarjeta           STRING    NOT NULL,
  monto                FLOAT64,
  moneda               STRING,
  comercio             STRING,
  categoria            STRING,
  pais                 STRING,
  pais_origen_tarjeta  STRING,
  ciudad               STRING,
  timestamp            TIMESTAMP NOT NULL,
  es_sospechosa        BOOL,
  razones              STRING,
  fecha_proceso        TIMESTAMP
)
PARTITION BY DATE(timestamp)
CLUSTER BY id_tarjeta
OPTIONS (description = 'Transacciones evaluadas por el pipeline de Dataflow');

-- Alertas generadas (insertadas por la Cloud Function)
CREATE TABLE IF NOT EXISTS `fraude.alertas` (
  id_alerta             STRING NOT NULL,
  id_transaccion        STRING,
  id_tarjeta            STRING,
  monto                 FLOAT64,
  razones               STRING,
  origen                STRING,   -- REGLAS_STREAMING | VENTANA_FRECUENCIA | BQML
  timestamp_transaccion TIMESTAMP,
  timestamp_alerta      TIMESTAMP
)
PARTITION BY DATE(timestamp_alerta)
OPTIONS (description = 'Alertas de fraude registradas por la Cloud Function');

-- Dead letter: mensajes que no pudieron parsearse en el pipeline
CREATE TABLE IF NOT EXISTS `fraude.transacciones_error` (
  mensaje_crudo  STRING,
  error          STRING,
  fecha_proceso  TIMESTAMP
)
OPTIONS (description = 'Mensajes inválidos capturados por la rama dead-letter del pipeline');

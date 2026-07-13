-- =============================================================================
-- 04_prediccion_bqml.sql: Scoring de las transacciones en streaming
-- Complementa las reglas del pipeline: encuentra fraudes que las reglas no ven.
-- Puede programarse cada 15 min con BigQuery Scheduled Queries.
-- =============================================================================

WITH recientes AS (
  SELECT
    id_transaccion,
    id_tarjeta,
    monto,
    EXTRACT(HOUR FROM DATETIME(timestamp, 'America/Mexico_City')) AS hora_dia,
    IF(pais != pais_origen_tarjeta, 1, 0) AS pais_distinto,
    categoria,
    timestamp
  FROM `fraude.transacciones`
  WHERE timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 15 MINUTE)
    AND es_sospechosa = FALSE          -- solo las que las reglas dejaron pasar
)
SELECT
  id_transaccion,
  id_tarjeta,
  monto,
  timestamp,
  p.prob AS probabilidad_fraude
FROM ML.PREDICT(MODEL `fraude.modelo_fraude`, TABLE recientes),
UNNEST(predicted_es_fraude_probs) AS p
WHERE p.label = TRUE
  AND p.prob > 0.80                    -- umbral de alerta
ORDER BY p.prob DESC;

-- =============================================================================
-- 02_datos_historicos.sql: Genera un histórico sintético ETIQUETADO
-- para entrenar el modelo de BigQuery ML (no se necesita dataset externo).
-- 50,000 transacciones: ~4% fraudulentas con patrones realistas.
-- =============================================================================

CREATE OR REPLACE TABLE `fraude.historico_etiquetado` AS
WITH base AS (
  SELECT
    GENERATE_UUID() AS id_transaccion,
    CONCAT('tarj-', CAST(MOD(CAST(FLOOR(RAND() * 500) AS INT64), 500) AS STRING)) AS id_tarjeta,
    RAND() AS r_fraude,
    RAND() AS r_monto,
    RAND() AS r_hora,
    RAND() AS r_pais
  FROM UNNEST(GENERATE_ARRAY(1, 50000))
)
SELECT
  id_transaccion,
  id_tarjeta,
  -- Fraudes (~4%): montos altos; normales: distribución log-normal aproximada
  CASE
    WHEN r_fraude < 0.04 THEN ROUND(5000 + r_monto * 60000, 2)
    ELSE ROUND(EXP(4 + r_monto * 4), 2)
  END AS monto,
  -- Hora del día: los fraudes se concentran en la madrugada
  CASE
    WHEN r_fraude < 0.04 THEN CAST(FLOOR(r_hora * 6) AS INT64)        -- 0 a 5 am
    ELSE CAST(FLOOR(6 + r_hora * 18) AS INT64)                         -- 6 a 23
  END AS hora_dia,
  -- País distinto al de emisión: mucho más frecuente en fraude
  CASE
    WHEN r_fraude < 0.04 AND r_pais < 0.7 THEN 1
    WHEN r_fraude >= 0.04 AND r_pais < 0.02 THEN 1
    ELSE 0
  END AS pais_distinto,
  CASE
    WHEN r_fraude < 0.04 THEN ['ecommerce', 'electronica', 'desconocida'][OFFSET(CAST(FLOOR(r_pais * 3) AS INT64))]
    ELSE ['abarrotes', 'transporte', 'restaurantes', 'gasolina', 'salud'][OFFSET(CAST(FLOOR(r_pais * 5) AS INT64))]
  END AS categoria,
  IF(r_fraude < 0.04, TRUE, FALSE) AS es_fraude
FROM base;

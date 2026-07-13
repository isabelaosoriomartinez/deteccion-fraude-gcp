-- =============================================================================
-- 05_consultas_dashboard.sql: Consultas base para el dashboard de Looker Studio
-- =============================================================================

-- KPI: resumen del día
SELECT
  COUNT(*) AS total_transacciones,
  COUNTIF(es_sospechosa) AS sospechosas,
  ROUND(COUNTIF(es_sospechosa) / COUNT(*) * 100, 2) AS pct_sospechosas,
  ROUND(SUM(IF(es_sospechosa, monto, 0)), 2) AS monto_en_riesgo_mxn
FROM `fraude.transacciones`
WHERE DATE(timestamp) = CURRENT_DATE('America/Mexico_City');

-- Serie de tiempo: transacciones y alertas por minuto (última hora)
SELECT
  TIMESTAMP_TRUNC(timestamp, MINUTE) AS minuto,
  COUNT(*) AS transacciones,
  COUNTIF(es_sospechosa) AS sospechosas
FROM `fraude.transacciones`
WHERE timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
GROUP BY minuto
ORDER BY minuto;

-- Distribución de razones de alerta
SELECT
  razon,
  COUNT(*) AS total
FROM `fraude.alertas`, UNNEST(SPLIT(razones, ',')) AS razon
WHERE DATE(timestamp_alerta) >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
GROUP BY razon
ORDER BY total DESC;

-- Top 10 tarjetas con más alertas (posibles tarjetas comprometidas)
SELECT
  id_tarjeta,
  COUNT(*) AS alertas,
  MAX(timestamp_alerta) AS ultima_alerta
FROM `fraude.alertas`
GROUP BY id_tarjeta
ORDER BY alertas DESC
LIMIT 10;

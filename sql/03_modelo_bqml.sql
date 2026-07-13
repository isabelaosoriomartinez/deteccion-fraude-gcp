-- =============================================================================
-- 03_modelo_bqml.sql: Entrenamiento del modelo de clasificación con BigQuery ML
-- Regresión logística: interpretable, rápida y suficiente como línea base.
-- =============================================================================

CREATE OR REPLACE MODEL `fraude.modelo_fraude`
OPTIONS (
  model_type = 'LOGISTIC_REG',
  input_label_cols = ['es_fraude'],
  auto_class_weights = TRUE,          -- compensa el desbalance (~4% de fraude)
  data_split_method = 'AUTO_SPLIT'
) AS
SELECT
  monto,
  hora_dia,
  pais_distinto,
  categoria,
  es_fraude
FROM `fraude.historico_etiquetado`;

-- Evaluación del modelo (precision, recall, AUC-ROC, etc.)
SELECT * FROM ML.EVALUATE(MODEL `fraude.modelo_fraude`);

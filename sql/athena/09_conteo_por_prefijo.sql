-- Paso 9 · Conteo por prefijo (debe coincidir con la tabla del resumen de generar_manifiesto.py)
SELECT
  prefijo,
  count(*)                                                  AS objetos,
  count(DISTINCT regexp_extract("key", '^raw/([^/]+)/', 1)) AS sin,
  sum("size")                                               AS bytes,
  min(last_modified)                                        AS primer_last_modified,
  max(last_modified)                                        AS ultimo_last_modified
FROM manifiesto_historico
GROUP BY prefijo
ORDER BY objetos DESC, prefijo

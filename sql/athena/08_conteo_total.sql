-- Paso 8 · Totales del inventario y del manifiesto.
-- objetos_manifiesto debe coincidir con generar_manifiesto.py --todo; descartadas son claves con otro formato.
-- Las claves descartadas se listan en un manifiesto de revisión aparte (apartado 5.4); en staging fueron 0 (Tabla 4).
SELECT
  (SELECT count(*) FROM inventario_raw_events)                                              AS filas_inventario,
  (SELECT count(*) FROM manifiesto_historico)                                               AS objetos_manifiesto,
  (SELECT count(*) FROM inventario_raw_events) - (SELECT count(*) FROM manifiesto_historico) AS descartadas,
  (SELECT count(DISTINCT prefijo) FROM manifiesto_historico)                                AS prefijos,
  (SELECT count(DISTINCT regexp_extract("key", '^raw/([^/]+)/', 1)) FROM manifiesto_historico) AS sin_distintos,
  (SELECT sum("size") FROM manifiesto_historico)                                            AS bytes,
  (SELECT count_if(fuera_de_catalogo) FROM manifiesto_historico)                            AS fuera_de_catalogo

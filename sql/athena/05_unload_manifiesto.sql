-- Paso 5 · Generar el manifiesto de carga histórica (misma lógica que scripts/generar_manifiesto.py)
--   - solo claves raw/<SIN>/AAAA/MM/DD/<archivo>.json
--   - prefijo = letras iniciales del SIN, en mayúsculas
--   - marca los prefijos que no están en dim_practica
--   - escribe Parquet particionado por prefijo (una práctica = una partición)
--   - UNLOAD admite como máximo 100 particiones: con más prefijos, se ejecuta por grupos de prefijos
-- Cada intento escribe en un destino nuevo (MANIFIESTO_ID con fecha y número de intento):
-- con partitioned_by, repetir el UNLOAD sobre el mismo destino añade archivos.
-- Solo se publica el manifiesto que supera los pasos 8 y 9.
UNLOAD (
  SELECT
    i."bucket",
    i."key",
    i."size",
    i."e_tag",
    i."last_modified_date" AS last_modified,
    (d.prefix_record IS NULL) AS fuera_de_catalogo,
    upper(regexp_extract(i."key", '^raw/([A-Za-z]+)', 1)) AS prefijo
  FROM inventario_raw_events i
  LEFT JOIN (
    SELECT prefix_record FROM dim_practica WHERE snapshot_date = '${SNAPSHOT_DATE}'
  ) d
    ON d.prefix_record = upper(regexp_extract(i."key", '^raw/([A-Za-z]+)', 1))
  WHERE regexp_like(i."key", '^raw/[A-Za-z][^/]*/[0-9]{4}/[0-9]{2}/[0-9]{2}/[^/]+\.json$')
)
TO 's3://${S3_BUCKET_ANALITICA}/manifests/historico/${MANIFIESTO_ID}/'
WITH (format = 'PARQUET', compression = 'SNAPPY', partitioned_by = ARRAY['prefijo'])

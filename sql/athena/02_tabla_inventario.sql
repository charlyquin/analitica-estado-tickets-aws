-- Paso 2 · Tabla externa sobre el reporte Parquet de S3 Inventory del bucket de eventos (DDL, coste 0)
-- La carpeta data/ debe contener solo el reporte de la ejecución que se quiere analizar.
CREATE EXTERNAL TABLE IF NOT EXISTS inventario_raw_events (
  `bucket` string,
  `key` string,
  `size` bigint,
  `last_modified_date` timestamp,
  `e_tag` string
)
STORED AS PARQUET
LOCATION '${S3_RUTA_INVENTARIO}'

-- Paso 3 · Tabla externa sobre el catálogo de prácticas dim_practica, particionada por snapshot_date (DDL, coste 0)
CREATE EXTERNAL TABLE IF NOT EXISTS dim_practica (
  id_practica int,
  titulo_practica string,
  prefix_record string,
  activa boolean,
  id_region int,
  origen string
)
PARTITIONED BY (snapshot_date string)
STORED AS PARQUET
LOCATION 's3://${S3_BUCKET_ANALITICA}/reference/dim_practica/'

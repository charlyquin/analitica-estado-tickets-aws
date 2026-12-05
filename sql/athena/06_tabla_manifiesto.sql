-- Paso 6 · Tabla externa sobre el manifiesto generado, para poder contarlo (DDL, coste 0)
CREATE EXTERNAL TABLE IF NOT EXISTS manifiesto_historico (
  `bucket` string,
  `key` string,
  `size` bigint,
  `e_tag` string,
  last_modified timestamp,
  fuera_de_catalogo boolean
)
PARTITIONED BY (prefijo string)
STORED AS PARQUET
LOCATION 's3://${S3_BUCKET_ANALITICA}/manifests/historico/${MANIFIESTO_ID}/'

-- Paso 4 · Registrar la partición del snapshot del catálogo (DDL, coste 0)
ALTER TABLE dim_practica ADD IF NOT EXISTS
PARTITION (snapshot_date = '${SNAPSHOT_DATE}')
LOCATION 's3://${S3_BUCKET_ANALITICA}/reference/dim_practica/snapshot_date=${SNAPSHOT_DATE}/'

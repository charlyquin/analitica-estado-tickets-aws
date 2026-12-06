-- Paso 11 · Tabla externa sobre ticket_status_monthly, con todas las versiones publicadas (DDL, coste 0)
-- Una fila por práctica, facility, mes del DOS, etapa y estado analítico en cada versión
CREATE EXTERNAL TABLE IF NOT EXISTS ticket_status_monthly (
  facility string,
  mes_dos string,
  etapa string,
  estado_analitico string,
  mes int,
  tickets bigint,
  eventos bigint
)
PARTITIONED BY (`version` string, dos_year string, practica string)
STORED AS PARQUET
LOCATION 's3://${S3_BUCKET_ANALITICA}/curated/ticket_status_monthly/'

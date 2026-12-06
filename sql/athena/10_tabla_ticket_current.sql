-- Paso 10 · Tabla externa sobre ticket_current, con todas las versiones publicadas (DDL, coste 0)
-- Una fila por ticket y versión. El job de Glue escribe curated/ticket_current/version=…/dos_year=…/practica=…/
CREATE EXTERNAL TABLE IF NOT EXISTS ticket_current (
  sin string,
  prefijo string,
  facility string,
  dos date,
  mes_dos string,
  origen_app string,
  status_original string,
  etapa string,
  estado_analitico string,
  prioridad_estado int,
  eventos bigint,
  dos_distintos int,
  desempate string,
  key_ultimo string,
  last_modified_ultimo timestamp,
  fecha_transaccion_ultimo timestamp
)
PARTITIONED BY (`version` string, dos_year string, practica string)
STORED AS PARQUET
LOCATION 's3://${S3_BUCKET_ANALITICA}/curated/ticket_current/'

-- Paso 1 · Base de datos analítica en el catálogo de Glue (DDL: no escanea datos, coste 0)
CREATE DATABASE IF NOT EXISTS ${ATHENA_DB}
COMMENT 'Catálogo analítico del log transaccional (inventario, manifiestos y referencias)'

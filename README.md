# Analítica del estado de tickets con registros transaccionales en AWS

![pruebas](https://github.com/charlyquin/analitica-estado-tickets-aws/actions/workflows/pruebas.yml/badge.svg)

Código de la solución del Trabajo Fin de Máster *Analítica del Estado de Tickets con Registros Transaccionales en AWS* (Máster en Big Data, UNIR).

La solución consolida el último estado de cada ticket a partir de los eventos JSON que un servicio de log transaccional guarda en Amazon S3, y publica conteos agregados por mes de servicio para un dashboard. Este repositorio contiene solo el código de la solución. El servicio transaccional que produce los eventos pertenece a la organización y no se publica, ni tampoco datos reales, nombres de buckets o identificadores de cuentas.

## Estado

El repositorio crece por incrementos, según el plan de desarrollo del TFM. Hoy incluye la carga histórica e incremental, la API y el dashboard:

| Componente | Qué hace |
|---|---|
| `scripts/catalogo_a_parquet.py` | Valida el catálogo de prácticas (CSV) y lo convierte en la dimensión `dim_practica` en Parquet, con partición `snapshot_date` |
| `scripts/generar_manifiesto.py` | Genera en local el manifiesto de carga histórica (lista explícita de objetos JSON) a partir del reporte de S3 Inventory, con comprobación de MD5 |
| `sql/athena/01–09` | Genera el mismo manifiesto con Athena, sin descargar el inventario, y lo cuenta para compararlo con la versión local |
| `sql/athena/10–17` | Tablas de Athena sobre `ticket_current` y `ticket_status_monthly` (todas las versiones), vista de la versión vigente, comprobación de conteos y dos consultas tipo del dashboard |
| `scripts/ejecutar_athena.sh` y `scripts/renderizar_sql.py` | Lanzan una plantilla SQL en Athena con los valores de `.env` |
| `scripts/inventario_parquet.py` y `scripts/ver_parquet.py` | Describen la estructura y el volumen del reporte de S3 Inventory (esquema, métricas, figuras), con claves enmascaradas |
| `scripts/zona_horaria.py` | Compara la fecha de la ruta en S3 con `last_modified_date` para deducir la zona horaria con la que se construye la ruta |
| `scripts/generar_datos_sinteticos.py` | Crea un inventario sintético con la misma estructura que el real, para probar todo sin datos de la organización |
| `scripts/manifiesto_desde_claves.sh` | Genera un manifiesto en el formato del consumidor de SQS a partir de una lista de claves de S3 (fecha de escritura con `head-object`), para probar llegadas tardías y reprocesamiento |
| `scripts/comparar_monthly.py` | Compara el Parquet de `ticket_status_monthly` con un recuento de referencia (CSV) por práctica, facility, mes del DOS, etapa y estado analítico |
| `sqs/` | Consumidor (Lambda) de los avisos de S3 en SQS que escribe manifiestos incrementales en JSON Lines antes de confirmar los mensajes; política de la cola, rol mínimo de la Lambda y configuración de notificación del bucket (plantillas), con pruebas sin AWS |
| `coordinador/` | Lambda que EventBridge Scheduler invoca cada hora: si hay manifiestos pendientes, arranca el job de carga incremental; roles mínimos de la Lambda y del programador (plantillas) y pruebas sin AWS |
| `api/` | API de conteos (Lambda tras una HTTP API de API Gateway): valida los filtros, busca la respuesta en una caché de DynamoDB con clave por versión y, si falta, consulta Athena con parámetros; rol mínimo (plantilla) y pruebas sin AWS |
| `dashboard/` | Página con D3 servida por nginx, que hace de proxy de solo lectura hacia la API y añade el token en el servidor; acceso con usuario y contraseña y despliegue con Docker Compose detrás de traefik |
| `glue/` | Rol de servicio de Glue con permisos mínimos (`iam/`), job de validación de acceso (`validar_acceso_glue.py`), job de último estado por ticket (`ticket_current.py`), job de agregados mensuales (`ticket_status_monthly.py`), job de publicación por versiones (`publicar_version.py`), job de carga incremental (`carga_incremental.py`) y script que los crea (`crear_job_validar_acceso.sh`) |


## Requisitos

- Python 3.10 o superior.
- AWS CLI v2 configurado con un perfil de solo lectura, solo para ejecutar las consultas de Athena.

```bash
python3 -m venv .venv && . .venv/bin/activate
python3 -m pip install -r requirements.txt
cp .env.example .env   # y ajusta los valores
```

## Prueba rápida con datos sintéticos

```bash
make demo      # inventario sintético, catálogo en Parquet y manifiesto, sin acceso a AWS
make pruebas   # pruebas automáticas (también se ejecutan en GitHub Actions en cada push)
```

El `Makefile` muestra los comandos que ejecuta cada acción.

## Manifiesto con Athena

Las plantillas de `sql/athena/` usan variables `${...}` que se toman de `.env` (ver `.env.example`). Se ejecutan en orden:

```bash
make athena
```

Los pasos 1 a 4 y 6 son DDL y no escanean datos. El paso 5 (`UNLOAD`) escribe el manifiesto en Parquet particionado por prefijo de práctica, y los pasos 8 y 9 lo cuentan para compararlo con `generar_manifiesto.py`.

Después de cada publicación de los jobs de Glue se lanzan los pasos 10 a 17 uno a uno, con `VERSION` igual a la versión de `curated/_publicacion/vigente.json`:

```bash
for f in sql/athena/1[0-7]_*.sql; do bash scripts/ejecutar_athena.sh "$f" || break; done
```

## Datos y privacidad

- Las claves de S3 contienen el identificador del ticket (SIN), así que todo lo que se genera a partir de datos reales va a `datos/` o `salidas/`, que están fuera de Git.
- Los resúmenes y las muestras que imprimen los scripts enmascaran el SIN y el hash de cada clave.
- `datos_ejemplo/` y el generador sintético usan prefijos, SIN y buckets inventados.

## Licencia

MIT. Ver `LICENSE`.

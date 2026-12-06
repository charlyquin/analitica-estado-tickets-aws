"""Validación de acceso de Glue (P0.8): lee el manifiesto del piloto AT y escribe un Parquet mínimo.

Comprueba permisos y configuración, no la lógica de negocio (eso es P2.2).
Argumentos del job: --MANIFIESTO (s3://…/prefijo=AT/) y --SALIDA (s3://…/curated/validar_acceso_glue/).
No copia campos del paciente ni del usuario: solo SIN, DOS, Status, fecha y acción.

Lectura eficiente (corrige el timeout del 2026-12-06):
- Cada JSON ocupa una sola línea, así que se lee como JSON Lines (sin multiLine). Spark agrupa
  muchos archivos pequeños en cada tarea, en lugar de una tarea por archivo.
- Esquema explícito: evita la pasada previa de inferencia, que leía los 3.522 objetos una vez más.
- Una sola lectura de S3: los conteos se hacen sobre el Parquet ya escrito.
"""
import sys, time
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

args = getResolvedOptions(sys.argv, ['MANIFIESTO', 'SALIDA'])
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
t0 = time.time()

man = spark.read.parquet(args['MANIFIESTO'])
rutas = [f"s3://{r['bucket']}/{r['key']}" for r in man.select('bucket', 'key').collect()]
print(f'[validar] objetos en el manifiesto: {len(rutas)} ({time.time()-t0:.1f} s)')

esquema = StructType([
    StructField('SIN', StringType()), StructField('DOS', StringType()), StructField('Status', StringType()),
    StructField('Log', StructType([StructField('DATE OF TRANSACTION', StringType()), StructField('ACTION', StringType())])),
])
ev = spark.read.schema(esquema).json(rutas)
sel = ev.select(F.col('SIN').alias('sin'), F.col('DOS').alias('dos'), F.col('Status').alias('status_original'),
                F.col('Log.`DATE OF TRANSACTION`').alias('date_of_transaction'), F.col('Log.ACTION').alias('action'),
                F.input_file_name().alias('key'))
print(f'[validar] particiones de lectura: {sel.rdd.getNumPartitions()}')
sel.coalesce(1).write.mode('overwrite').parquet(args['SALIDA'])
print(f'[validar] Parquet escrito ({time.time()-t0:.1f} s)')

out = spark.read.parquet(args['SALIDA'])
r = out.agg(F.count('*').alias('eventos'), F.countDistinct('sin').alias('sin')).first()
print(f"[validar] eventos: {r['eventos']}; SIN distintos: {r['sin']}; esperado 3522 y 418 ({time.time()-t0:.1f} s)")

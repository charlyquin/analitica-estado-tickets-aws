"""Job de Glue de P2.3: agregados mensuales por estado (ticket_status_monthly).

Lee una versión de ticket_current (P2.2) y cuenta los tickets por práctica, facility,
mes del DOS, etapa y estado analítico (D20). Los tickets sin DOS válido (dos_year = UNKNOWN)
no entran en los agregados; su recuento se publica en el registro del job (D21).
Escribe Parquet particionado por año del DOS y práctica, con la versión en la ruta.

Argumentos: --CURATED (s3://…/curated/) y --VERSION (la misma de ticket_current, p. ej. v20261206_01).
Salida: CURATED/ticket_status_monthly/version=VERSION/dos_year=AAAA/practica=…/
"""
import sys
from pyspark.sql import functions as F

CLAVES = ['practica', 'facility', 'mes_dos', 'etapa', 'estado_analitico']

def configurar(spark):
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    # dos_year y practica se leen como texto: dos_year puede valer UNKNOWN (D21).
    spark.conf.set('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')

def leer_ticket_current(spark, ruta):
    return spark.read.option('basePath', ruta).parquet(ruta)

def agregar(tc, version):
    """Devuelve (agregados, tickets excluidos por DOS desconocido)."""
    validos = tc.filter((F.col('dos_year') != 'UNKNOWN') & (F.col('mes_dos') != 'UNKNOWN'))
    excluidos = tc.count() - validos.count()
    agg = (validos.groupBy('dos_year', *CLAVES)
           .agg(F.count('*').alias('tickets'), F.sum('eventos').cast('long').alias('eventos'))
           .withColumn('mes', F.substring('mes_dos', 6, 2).cast('int'))
           .withColumn('version', F.lit(version)))
    return agg.select(*CLAVES, 'mes', 'tickets', 'eventos', 'version', 'dos_year'), excluidos

def main():
    from awsglue.utils import getResolvedOptions
    from awsglue.context import GlueContext
    from pyspark.context import SparkContext
    import time
    args = getResolvedOptions(sys.argv, ['CURATED', 'VERSION'])
    spark = GlueContext(SparkContext.getOrCreate()).spark_session
    configurar(spark); t0 = time.time()
    base = args['CURATED'].rstrip('/')
    origen = f"{base}/ticket_current/version={args['VERSION']}/"
    destino = f"{base}/ticket_status_monthly/version={args['VERSION']}/"
    tc = leer_ticket_current(spark, origen).cache()
    agg, excluidos = agregar(tc, args['VERSION'])
    print(f'[p2.3] tickets leídos de {origen}: {tc.count()}; excluidos por DOS desconocido: {excluidos} ({time.time()-t0:.1f} s)')
    agg.write.mode('overwrite').partitionBy('dos_year', 'practica').parquet(destino)
    out = spark.read.parquet(destino)
    r = out.agg(F.count('*').alias('filas'), F.sum('tickets').alias('tickets')).first()
    print(f"[p2.3] ticket_status_monthly escrito en {destino}: {r['filas']} filas, {r['tickets']} tickets ({time.time()-t0:.1f} s)")
    for row in out.groupBy('etapa', 'estado_analitico').agg(F.sum('tickets').alias('t')).orderBy('etapa', 'estado_analitico').collect():
        print(f"[p2.3] {row['etapa']} | {row['estado_analitico']} | {row['t']}")
    for row in out.groupBy('mes_dos').agg(F.sum('tickets').alias('t')).orderBy('mes_dos').collect():
        print(f"[p2.3] mes {row['mes_dos']} | {row['t']}")

if __name__ == '__main__':
    main()

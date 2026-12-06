"""Job de Glue de P2.4: publicación por versiones completas.

Valida que una versión de ticket_current y de ticket_status_monthly esté completa y sea coherente,
y solo entonces cambia el puntero de la versión vigente. El puntero es un único objeto JSON en S3:
su escritura es atómica, así que un lector ve la versión anterior o la nueva, nunca una mezcla.
Si una validación falla, el job termina con error y el puntero no cambia.

Validaciones:
  1. ticket_current tiene tickets y un SIN aparece una sola vez;
  2. ticket_status_monthly tiene filas, sin claves vacías ni conteos menores que 1;
  3. la suma de tickets de los agregados es igual a los tickets de ticket_current con DOS válido;
  4. las dos salidas tienen la versión pedida y la de los agregados coincide en la columna version.

Argumentos: --CURATED (s3://…/curated/), --VERSION y --CORTE (fecha de corte del manifiesto, AAAA-MM-DD).
Salida: CURATED/_publicacion/historial/version=VERSION.json y, al final, CURATED/_publicacion/vigente.json.
"""
import sys, json, datetime
from pyspark.sql import functions as F

CLAVES = ['practica', 'facility', 'mes_dos', 'etapa', 'estado_analitico']
PUNTERO = '_publicacion/vigente.json'

def configurar(spark):
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    spark.conf.set('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')

def leer(spark, ruta):
    return spark.read.option('basePath', ruta).parquet(ruta)

def validar(tc, ms, version):
    """Devuelve (resumen, errores). Una lista de errores vacía permite publicar."""
    errores = []
    r = tc.agg(F.count('*').alias('n'), F.countDistinct('sin').alias('sin'),
               F.sum(F.when(F.col('dos_year') == 'UNKNOWN', 1).otherwise(0)).alias('excl')).first()
    n_tc, n_sin, excl = r['n'], r['sin'], r['excl'] or 0
    if n_tc == 0: errores.append('ticket_current está vacío')
    if n_sin != n_tc: errores.append(f'ticket_current tiene SIN repetidos ({n_tc} filas, {n_sin} SIN)')
    m = ms.agg(F.count('*').alias('filas'), F.sum('tickets').alias('tickets'),
               F.sum(F.when(F.col('tickets') < 1, 1).otherwise(0)).alias('malos'),
               F.sum(F.when(F.greatest(*[F.col(c).isNull() | (F.col(c) == '') for c in CLAVES]), 1).otherwise(0)).alias('vacias'),
               F.countDistinct('version').alias('versiones'), F.min('version').alias('v')).first()
    filas, t_ms = m['filas'], m['tickets'] or 0
    if filas == 0: errores.append('ticket_status_monthly está vacío')
    if m['malos']: errores.append(f"ticket_status_monthly tiene {m['malos']} filas con menos de 1 ticket")
    if m['vacias']: errores.append(f"ticket_status_monthly tiene {m['vacias']} filas con claves vacías")
    if filas and (m['versiones'] != 1 or m['v'] != version):
        errores.append(f"ticket_status_monthly no corresponde a la versión {version}")
    if t_ms != n_tc - excl:
        errores.append(f'los agregados suman {t_ms} tickets y ticket_current tiene {n_tc - excl} con DOS válido')
    resumen = {'tickets': n_tc, 'tickets_excluidos_dos': excl, 'filas_monthly': filas, 'tickets_monthly': t_ms}
    return resumen, errores

def documento(version, corte, base, resumen, anterior, ahora=None):
    ahora = ahora or datetime.datetime.now(datetime.timezone.utc)
    return {'version': version, 'corte': corte, 'publicado_utc': ahora.strftime('%Y-%m-%dT%H:%M:%SZ'),
            'ticket_current': f'{base}/ticket_current/version={version}/',
            'ticket_status_monthly': f'{base}/ticket_status_monthly/version={version}/',
            **resumen, 'anterior': anterior}

class S3:
    """Lectura y escritura de objetos JSON pequeños en S3 (se sustituye por un doble en las pruebas)."""
    def __init__(self, cliente): self.c = cliente
    def leer(self, bucket, key):
        try: return json.loads(self.c.get_object(Bucket=bucket, Key=key)['Body'].read())
        except self.c.exceptions.NoSuchKey: return None
    def escribir(self, bucket, key, doc):
        self.c.put_object(Bucket=bucket, Key=key, Body=json.dumps(doc, ensure_ascii=False, indent=2).encode(),
                          ContentType='application/json')

def publicar(almacen, bucket, prefijo, doc):
    """Escribe el historial y, al final, el puntero."""
    almacen.escribir(bucket, f"{prefijo}_publicacion/historial/version={doc['version']}.json", doc)
    almacen.escribir(bucket, f'{prefijo}{PUNTERO}', doc)

def separar(uri):
    sin = uri.replace('s3://', '', 1); b, _, p = sin.partition('/')
    return b, (p.rstrip('/') + '/') if p else ''

def main():
    from awsglue.utils import getResolvedOptions
    from awsglue.context import GlueContext
    from pyspark.context import SparkContext
    import boto3, time
    args = getResolvedOptions(sys.argv, ['CURATED', 'VERSION', 'CORTE'])
    spark = GlueContext(SparkContext.getOrCreate()).spark_session
    configurar(spark); t0 = time.time()
    base = args['CURATED'].rstrip('/'); v = args['VERSION']
    tc = leer(spark, f'{base}/ticket_current/version={v}/')
    ms = leer(spark, f'{base}/ticket_status_monthly/version={v}/')
    resumen, errores = validar(tc, ms, v)
    print(f'[p2.4] versión {v}: {resumen} ({time.time()-t0:.1f} s)')
    if errores:
        for e in errores: print(f'[p2.4] ERROR de validación: {e}')
        raise SystemExit(f'[p2.4] versión {v} no publicada: {len(errores)} errores; el puntero no cambia')
    bucket, prefijo = separar(base)
    almacen = S3(boto3.client('s3'))
    previo = almacen.leer(bucket, f'{prefijo}{PUNTERO}')
    anterior = previo['version'] if previo else None
    doc = documento(v, args['CORTE'], base, resumen, anterior)
    publicar(almacen, bucket, prefijo, doc)
    print(f'[p2.4] puntero s3://{bucket}/{prefijo}{PUNTERO}: {anterior} -> {v} ({time.time()-t0:.1f} s)')

if __name__ == '__main__':
    main()

"""Job de Glue de P3.2: carga incremental y publicación de una versión nueva.

Cada ejecución:
  1. toma los manifiestos JSON Lines de manifests/incremental/pendiente/ (los escribe el consumidor de SQS, P3.1);
  2. se queda con las referencias de las prácticas del alcance (--PREFIJOS) y lee esos JSON una sola vez;
  3. normaliza los eventos con las mismas funciones de ticket_current.py y los guarda en el almacén de eventos
     curated/eventos/prefijo=…/lote=…/ (el lote es un hash de los manifiestos: repetirlo sobrescribe lo mismo);
  4. recalcula el último estado de los tickets de las prácticas afectadas con TODOS sus eventos del almacén
     (carga histórica + lotes anteriores + lote nuevo), con la misma deduplicación y el mismo orden (D14, D17, D21);
     las prácticas no afectadas se copian de la versión vigente;
  5. calcula ticket_status_monthly, valida la versión (publicar_version.validar), registra las particiones en
     Athena, cambia el puntero vigente.json y recrea la vista de la versión vigente;
  6. solo al final mueve los manifiestos a manifests/incremental/procesados/version=…/.
Si algo falla antes del puntero, la versión vigente no cambia y los manifiestos siguen pendientes para el
próximo intento. El solapamiento con la carga histórica (un mismo objeto en el inventario y en un aviso) se
resuelve en la deduplicación por clave del objeto.

Carga inicial del almacén: con --HISTORICO <manifiesto Parquet de la carga histórica> el job guarda esos
eventos como lote «historico» y recalcula las prácticas; sin pendientes, la versión resultante debe
reproducir la vigente (prueba de reconciliación).

Argumentos: --CURATED (s3://…/curated/), --CATALOGO (dim_practica en Parquet), --PREFIJOS (p. ej. XA,XB; vacío =
todas), --ATHENA_BASE, --ATHENA_SALIDA (s3://…/athena-results/coordinador/) y, opcionales, --HISTORICO y --CORTE
(fecha de corte fija, p. ej. la del inventario en la carga inicial del almacén).
"""
import sys, json, time, hashlib, datetime
from pyspark.sql import functions as F
import ticket_current as TC
import ticket_status_monthly as TSM
import publicar_version as PV

PENDIENTE = 'manifests/incremental/pendiente/'
PROCESADOS = 'manifests/incremental/procesados/'

def prefijo_de(col_sin):
    p = F.upper(F.regexp_extract(col_sin, '^([A-Za-z]+)', 1))
    return F.when(p == '', 'UNKNOWN').otherwise(p)

def lote_id(nombres):
    return hashlib.sha256('\n'.join(sorted(nombres)).encode()).hexdigest()[:16]

def version_id(ahora=None):
    ahora = ahora or datetime.datetime.now(datetime.timezone.utc)
    return ahora.strftime('v%Y%m%d_%H%M')

def filtrar_refs(refs, prefijos):
    """refs: (bucket, key, last_modified). Quita repetidos por key (queda el aviso más antiguo) y, si hay
    alcance, deja solo las claves raw/<SIN>/… cuyo prefijo de SIN está en prefijos."""
    refs = (refs.withColumn('_p', prefijo_de(F.regexp_extract('key', r'^raw/([^/]+)/', 1)))
                .groupBy('bucket', 'key', '_p').agg(F.min('last_modified').alias('last_modified')))
    if prefijos:
        refs = refs.filter(F.col('_p').isin(list(prefijos)))
    return refs.drop('_p')

def eventos_lote(texto, refs):
    """Eventos normalizados (TC.eventos) con su prefijo de práctica."""
    return TC.eventos(texto, refs).withColumn('prefijo', prefijo_de(F.col('sin')))

def guardar_eventos(ev, ruta_eventos, lote):
    (ev.withColumn('lote', F.lit(lote))
       .write.mode('overwrite').partitionBy('prefijo', 'lote').parquet(ruta_eventos))

def nueva_version(spark, ruta_eventos, afectados, tc_prev, catalogo):
    """ticket_current completo: prácticas afectadas recalculadas desde el almacén y el resto de la versión previa."""
    ev = (spark.read.parquet(ruta_eventos).filter(F.col('prefijo').isin(list(afectados)))
          .drop('lote', 'prefijo'))
    ev_d, dup_k, dup_n = TC.deduplicar(ev)
    nuevo = TC.consolidar(ev_d, catalogo)
    if tc_prev is not None:
        resto = tc_prev.filter(~F.col('prefijo').isin(list(afectados))).select(*nuevo.columns)
        nuevo = nuevo.unionByName(resto)
    return nuevo, ev.count(), dup_k.count(), dup_n.count()

class Athena:
    def __init__(self, cliente, base, salida, grupo='primary'):
        self.c, self.base, self.salida, self.grupo = cliente, base, salida, grupo
    def ejecutar(self, sql, limite=300):
        q = self.c.start_query_execution(QueryString=sql, WorkGroup=self.grupo,
                                         QueryExecutionContext={'Database': self.base},
                                         ResultConfiguration={'OutputLocation': self.salida})['QueryExecutionId']
        t0 = time.time()
        while True:
            st = self.c.get_query_execution(QueryExecutionId=q)['QueryExecution']['Status']
            if st['State'] == 'SUCCEEDED': return q
            if st['State'] in ('FAILED', 'CANCELLED'):
                raise RuntimeError(f"Athena {st['State']} en «{sql[:60]}»: {st.get('StateChangeReason', '')}")
            if time.time() - t0 > limite: raise TimeoutError(sql[:60])
            time.sleep(1)

def nuevo_corte(previo, ultimo_evento, forzado=None):
    """Fecha de corte de la versión: hasta dónde llegan los datos incluidos. Nunca retrocede: es el máximo
    entre el corte de la versión anterior y la escritura del último evento del lote (ISO 8601, comparable como
    texto). Con --CORTE se fija a mano, como en la carga histórica (fecha del inventario)."""
    if forzado: return forzado
    c = [x for x in (previo, ultimo_evento) if x]
    return max(c) if c else None

def sql_vista(version):
    assert version.replace('_', '').isalnum()
    return ('CREATE OR REPLACE VIEW ticket_status_monthly_vigente AS\n'
            'SELECT "version", practica, facility, dos_year, mes_dos, mes, etapa, estado_analitico, tickets, eventos\n'
            f"FROM ticket_status_monthly\nWHERE \"version\" = '{version}'")

def main():
    from awsglue.utils import getResolvedOptions
    from awsglue.context import GlueContext
    from pyspark.context import SparkContext
    import boto3
    args = getResolvedOptions(sys.argv, ['CURATED', 'CATALOGO', 'PREFIJOS', 'ATHENA_BASE', 'ATHENA_SALIDA'])
    historico = getResolvedOptions(sys.argv, ['HISTORICO'])['HISTORICO'] if '--HISTORICO' in sys.argv else ''
    forzado = getResolvedOptions(sys.argv, ['CORTE'])['CORTE'] if '--CORTE' in sys.argv else None
    spark = GlueContext(SparkContext.getOrCreate()).spark_session
    TC.configurar(spark)
    spark.conf.set('spark.sql.sources.partitionOverwriteMode', 'dynamic')
    spark.conf.set('spark.sql.files.ignoreMissingFiles', 'true')   # un objeto borrado tras el aviso no bloquea el lote
    spark.conf.set('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
    t0 = time.time()
    base = args['CURATED'].rstrip('/'); bucket, pref = PV.separar(base)
    prefijos = {p.strip().upper() for p in args['PREFIJOS'].split(',') if p.strip()}
    s3 = boto3.client('s3'); almacen = PV.S3(s3)
    # 1. manifiestos pendientes
    pendientes = []
    for pag in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=PENDIENTE):
        pendientes += [o['Key'] for o in pag.get('Contents', []) if o['Key'].endswith('.jsonl')]
    print(f'[p3.2] manifiestos pendientes: {len(pendientes)}; histórico: {historico or "no"}; alcance: {sorted(prefijos) or "todas"}')
    if not pendientes and not historico:
        print('[p3.2] nada que procesar'); return
    v = version_id(); ruta_ev = f'{base}/eventos'
    lotes = []
    if historico:
        lotes.append(('historico', spark.read.parquet(historico).select('bucket', 'key', 'last_modified')))
    if pendientes:
        inc = spark.read.json([f's3://{bucket}/{k}' for k in pendientes]).select('bucket', 'key', 'last_modified')
        lotes.append((lote_id(pendientes), inc))
    afectados, corte = set(), None
    for lote, refs in lotes:
        refs = filtrar_refs(refs, prefijos).cache()
        rutas = [f"s3://{r['bucket']}/{r['key']}" for r in refs.select('bucket', 'key').collect()]
        print(f'[p3.2] lote {lote}: {len(rutas)} objetos del alcance ({time.time()-t0:.1f} s)')
        if not rutas: continue
        ev = eventos_lote(TC.leer_texto(spark, rutas), refs).cache()
        guardar_eventos(ev, ruta_ev, lote)
        afectados |= {r['prefijo'] for r in ev.select('prefijo').distinct().collect()}
        m = ev.agg(F.max('last_modified')).first()[0]
        corte = max(filter(None, [corte, m])) if m else corte
    if not afectados:
        print('[p3.2] ningún evento del alcance; no se publica versión')
    else:
        previo = almacen.leer(bucket, f'{pref}{PV.PUNTERO}')
        tc_prev = PV.leer(spark, previo['ticket_current']) if previo else None
        cat = spark.read.parquet(args['CATALOGO'])
        tc, n_ev, dk, dn = nueva_version(spark, ruta_ev, afectados, tc_prev, cat)
        d_tc = f'{base}/ticket_current/version={v}/'
        tc.write.mode('overwrite').partitionBy('dos_year', 'practica').parquet(d_tc)
        tc = PV.leer(spark, d_tc).cache()
        ms, excl = TSM.agregar(tc, v)
        d_ms = f'{base}/ticket_status_monthly/version={v}/'
        ms.write.mode('overwrite').partitionBy('dos_year', 'practica').parquet(d_ms)
        ms = PV.leer(spark, d_ms)
        resumen, errores = PV.validar(tc, ms, v)
        print(f'[p3.2] versión {v}: prácticas recalculadas {sorted(afectados)}; eventos {n_ev}; '
              f'duplicados por key {dk}, por llave natural {dn}; {resumen} ({time.time()-t0:.1f} s)')
        if errores:
            for e in errores: print(f'[p3.2] ERROR de validación: {e}')
            raise SystemExit(f'[p3.2] versión {v} no publicada; los manifiestos siguen pendientes')
        at = Athena(boto3.client('athena'), args['ATHENA_BASE'], args['ATHENA_SALIDA'])
        at.ejecutar('MSCK REPAIR TABLE ticket_current'); at.ejecutar('MSCK REPAIR TABLE ticket_status_monthly')
        c = nuevo_corte((previo or {}).get('corte'), corte.strftime('%Y-%m-%dT%H:%M:%SZ') if corte else None, forzado)
        doc = PV.documento(v, c, base, resumen, previo['version'] if previo else None)
        PV.publicar(almacen, bucket, pref, doc)
        at.ejecutar(sql_vista(v))
        print(f"[p3.2] puntero: {doc['anterior']} -> {v}; corte {c} ({time.time()-t0:.1f} s)")
        for row in ms.groupBy('etapa', 'estado_analitico').agg(F.sum('tickets').alias('t')).orderBy('etapa', 'estado_analitico').collect():
            print(f"[p3.2] {row['etapa']} | {row['estado_analitico']} | {row['t']}")
    # 6. archivar los manifiestos procesados
    for k in pendientes:
        destino = f"{PROCESADOS}version={v}/{k[len(PENDIENTE):]}"
        s3.copy_object(Bucket=bucket, Key=destino, CopySource={'Bucket': bucket, 'Key': k})
        s3.delete_object(Bucket=bucket, Key=k)
    print(f'[p3.2] manifiestos archivados: {len(pendientes)} en {PROCESADOS}version={v}/ ({time.time()-t0:.1f} s)')

if __name__ == '__main__':
    main()

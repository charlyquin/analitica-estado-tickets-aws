"""Job de Glue de P2.2: último estado de cada ticket (ticket_current).

Aplica las reglas del apartado 5.4 del TFM (D14, D17, D20 y D21), las mismas que
scripts/referencia_esperada.py implementa por separado para el recuento de referencia:
  1. normaliza los nombres de campo sin distinguir mayúsculas ni espacios;
  2. marca la calidad de cada evento (SIN, fecha de transacción y acción);
  3. elimina copias por la clave del objeto y por la llave natural SIN + fecha + acción + usuario;
  4. ordena por fecha de transacción, fecha de escritura en S3, prioridad y clave del objeto;
  5. clasifica el último evento con la Tabla 5 y toma su DOS.
No guarda campos del paciente ni del usuario. USERNAME solo entra en el hash de la llave natural.

Lectura (lección de EV-020): cada JSON ocupa una línea; se leen como texto en lotes, una sola vez.

Argumentos: --MANIFIESTO (Parquet con bucket, key y last_modified), --CATALOGO (dim_practica en Parquet),
--SALIDA (s3://…/curated/) y --VERSION (identificador de la publicación, p. ej. v20261206_01).
"""
import sys
from pyspark.sql import functions as F, Window

MDWEB = {'TICKET NOT PUBLISHED': 5, 'POOL': 10, 'PENDING': 15, 'SUBMIT': 20, 'MDCAPTURE': 20,
         'ACCEPTED': 25, 'RECORD': 25, 'RCM PROCESS': 30, 'CANCELLED': 100, 'HISTORY': 100}
RCMLINX = {'PENDING FOR SCAN': 35, 'CODING/DEMO': 35, 'CODING': 40, 'DEMOGRAPHER': 40,
           'ESCALATED CODER': 50, 'ESCALATED DEMO': 50, 'ESCALATED CODER DEMO': 50,
           'QA CODER': 50, 'QA DEMO': 50, 'QA CODER DEMO': 50,
           'READY TO UPLOAD': 60, 'FAILED TO UPLOAD': 60, 'HISTORY': 100}

def _mapa(d):
    return F.create_map(*[x for k, v in d.items() for x in (F.lit(k), F.lit(v))])

def _norm_keys(c):
    return F.transform_keys(c, lambda k, v: F.lower(F.regexp_replace(k, '[^A-Za-z0-9]', '')))

def configurar(spark):
    spark.conf.set('spark.sql.session.timeZone', 'UTC')          # D14: la fecha se toma tal como viene
    spark.conf.set('spark.sql.mapKeyDedupPolicy', 'LAST_WIN')     # dos variantes del mismo campo
    spark.conf.set('spark.sql.legacy.timeParserPolicy', 'CORRECTED')

def eventos(texto, manifiesto):
    """texto: DataFrame (value, ruta) con una fila por JSON. manifiesto: (key, last_modified)."""
    top = _norm_keys(F.from_json('value', 'map<string,string>'))
    df = texto.select(top.alias('t'), F.regexp_extract('ruta', r'(raw/.*)$', 1).alias('key'))
    log = _norm_keys(F.from_json(F.col('t')['log'], 'map<string,string>'))
    df = df.select('key', 't', log.alias('l'))
    dt_raw = F.col('l')['dateoftransaction']
    df = df.select(
        'key',
        F.trim(F.coalesce(F.col('t')['sin'], F.lit(''))).alias('sin'),
        dt_raw.alias('dt_raw'),
        F.regexp_replace(F.substring(dt_raw, 1, 26), 'T', ' ').cast('timestamp').alias('dt'),
        F.trim(F.coalesce(F.col('l')['action'], F.lit(''))).alias('action'),
        F.coalesce(F.col('l')['username'], F.lit('')).alias('username'),
        F.col('t')['status'].alias('status_original'),
        F.col('t')['origin'].alias('origin'),
        F.to_date(F.substring(F.trim(F.col('t')['dos']), 1, 10), 'yyyy-MM-dd').alias('dos'),
        F.col('t')['facility'].alias('facility'))
    man = manifiesto.select('key', F.col('last_modified').cast('timestamp').alias('last_modified'))
    df = df.join(man, 'key', 'left')
    calidad = (F.when((F.col('sin') == '') | (F.upper('sin') == 'UNKNOWN'), 'sin_sin')
                .when(F.col('dt').isNull(), 'sin_fecha')
                .when(F.col('action') == '', 'sin_accion').otherwise('ok'))
    app = F.when(F.upper(F.trim(F.coalesce('origin', F.lit('')))) == 'RCMLINX', 'RCMLINX').otherwise('MDWEB')
    s = F.trim(F.coalesce('status_original', F.lit('')))
    su = F.upper(s)
    mdw, rcm = _mapa(MDWEB), _mapa(RCMLINX)
    es_mdweb = F.col('origen_app') == 'MDWEB'
    def st(etapa, estado, prio):
        return F.struct(F.lit(etapa).alias('etapa') if isinstance(etapa, str) else etapa.alias('etapa'),
                        F.lit(estado).alias('estado') if isinstance(estado, str) else estado.alias('estado'),
                        (F.lit(prio) if isinstance(prio, int) else prio).cast('int').alias('prio'))
    clase = (F.when(s == '', st('Sin clasificar', 'SIN_ESTADO', 0))
        .when(s == '**ANONYMISED**', st('Sin clasificar', 'ANONIMIZADO', 0))
        .when(es_mdweb & (su == 'ACCEPTED') & (F.upper('action') == 'RCM PROCESS'), st('RCMLINX', 'RCM PROCESS', 30))
        .when(es_mdweb & mdw[su].isNull(), st('Sin clasificar', 'DESCONOCIDO', 0))
        .when(es_mdweb & su.isin('CANCELLED', 'HISTORY'), st('Cerrado', su, 100))
        .when(es_mdweb & (su == 'RCM PROCESS'), st('RCMLINX', su, 30))
        .when(es_mdweb, st('MdWeb', su, mdw[su]))
        .when(rcm[su].isNull(), st('Sin clasificar', 'DESCONOCIDO', 0))
        .otherwise(st(F.when(su == 'HISTORY', 'Cerrado').otherwise('RCMLINX'), su, rcm[su])))
    df = df.withColumn('calidad', calidad).withColumn('origen_app', app).withColumn('c', clase)
    df = df.select('*', F.col('c.etapa').alias('etapa'), F.col('c.estado').alias('estado_analitico'),
                   F.col('c.prio').alias('prioridad')).drop('c', 'origin')
    clave = F.sha2(F.concat_ws('|', 'sin', F.coalesce('dt_raw', F.lit('None')), 'action', 'username'), 256)
    return df.withColumn('clave_evento', clave).drop('username')

def deduplicar(ev):
    w_k = Window.partitionBy('key').orderBy(F.col('last_modified').asc_nulls_first(), 'key')
    ev = ev.withColumn('_rk', F.row_number().over(w_k))
    dup_k = ev.filter('_rk > 1')
    ev = ev.filter('_rk = 1').drop('_rk')
    w_n = Window.partitionBy('clave_evento').orderBy(F.col('last_modified').asc_nulls_first(), 'key')
    ev = ev.withColumn('_rn', F.when(F.col('calidad') == 'ok', F.row_number().over(w_n)).otherwise(F.lit(1)))
    dup_n = ev.filter('_rn > 1')
    return ev.filter('_rn = 1').drop('_rn'), dup_k, dup_n

def consolidar(ev, catalogo):
    """ev: eventos ya deduplicados. catalogo: (prefix_record, titulo_practica). Devuelve ticket_current."""
    ok = ev.filter(F.col('calidad') == 'ok')
    w = Window.partitionBy('sin').orderBy(F.col('dt').desc(), F.col('last_modified').desc_nulls_last(),
                                          F.col('prioridad').desc(), F.col('key').desc())
    ok = (ok.withColumn('_r', F.row_number().over(w))
            .withColumn('_p_dt', F.lead('dt').over(w)).withColumn('_p_lm', F.lead('last_modified').over(w))
            .withColumn('_p_pr', F.lead('prioridad').over(w)).withColumn('_p_es', F.lead('estado_analitico').over(w))
            .withColumn('eventos', F.count('*').over(Window.partitionBy('sin')))
            .withColumn('doses', F.size(F.collect_set(F.coalesce(F.col('dos').cast('string'), F.lit('null'))).over(Window.partitionBy('sin')))))
    u = ok.filter('_r = 1')
    empate = (F.col('_p_dt') == F.col('dt')) & (F.col('_p_es') != F.col('estado_analitico'))
    desempate = (F.when(~F.coalesce(empate, F.lit(False)), F.lit(''))
                 .when(~F.col('_p_lm').eqNullSafe(F.col('last_modified')), 'escritura')
                 .when(F.col('_p_pr') != F.col('prioridad'), 'prioridad').otherwise('clave'))
    cat = catalogo.select(F.upper('prefix_record').alias('prefijo'), F.col('titulo_practica').alias('practica'))
    t = (u.withColumn('prefijo', F.coalesce(F.upper(F.regexp_extract('sin', '^([A-Za-z]+)', 1)), F.lit('UNKNOWN')))
          .withColumn('prefijo', F.when(F.col('prefijo') == '', 'UNKNOWN').otherwise(F.col('prefijo')))
          .join(F.broadcast(cat), 'prefijo', 'left')
          .withColumn('practica', F.coalesce('practica', F.lit('DESCONOCIDA')))
          .withColumn('mes_dos', F.coalesce(F.date_format('dos', 'yyyy-MM'), F.lit('UNKNOWN')))
          .withColumn('dos_year', F.coalesce(F.year('dos').cast('string'), F.lit('UNKNOWN')))
          .withColumn('desempate', desempate))
    return t.select('sin', 'practica', 'prefijo', 'facility', 'dos', 'mes_dos', 'dos_year', 'origen_app',
                    'status_original', 'etapa', 'estado_analitico', F.col('prioridad').alias('prioridad_estado'),
                    'eventos', F.col('doses').alias('dos_distintos'), 'desempate',
                    F.col('key').alias('key_ultimo'), F.col('last_modified').alias('last_modified_ultimo'),
                    F.col('dt').alias('fecha_transaccion_ultimo'))

def leer_texto(spark, rutas):
    return spark.read.text(rutas).select('value', F.input_file_name().alias('ruta'))

def main():
    from awsglue.utils import getResolvedOptions
    from awsglue.context import GlueContext
    from pyspark.context import SparkContext
    import time
    args = getResolvedOptions(sys.argv, ['MANIFIESTO', 'CATALOGO', 'SALIDA', 'VERSION'])
    spark = GlueContext(SparkContext.getOrCreate()).spark_session
    configurar(spark); t0 = time.time()
    man = spark.read.parquet(args['MANIFIESTO']).select('bucket', 'key', 'last_modified').cache()
    rutas = [f"s3://{r['bucket']}/{r['key']}" for r in man.select('bucket', 'key').collect()]
    print(f'[p2.2] objetos en el manifiesto: {len(rutas)} ({time.time()-t0:.1f} s)')
    ev = eventos(leer_texto(spark, rutas), man).cache()
    ev_d, dup_k, dup_n = deduplicar(ev)
    tc = consolidar(ev_d, spark.read.parquet(args['CATALOGO']))
    destino = f"{args['SALIDA'].rstrip('/')}/ticket_current/version={args['VERSION']}/"
    tc.write.mode('overwrite').partitionBy('dos_year', 'practica').parquet(destino)
    print(f'[p2.2] ticket_current escrito en {destino} ({time.time()-t0:.1f} s)')
    cal = {r['calidad']: r['n'] for r in ev_d.groupBy('calidad').agg(F.count('*').alias('n')).collect()}
    out = spark.read.parquet(destino)
    r = out.agg(F.count('*').alias('tickets'), F.sum(F.when(F.col('mes_dos') == 'UNKNOWN', 1).otherwise(0)).alias('sin_mes'),
                F.sum(F.when(F.col('desempate') != '', 1).otherwise(0)).alias('desempates')).first()
    print(f"[p2.2] eventos: {ev.count()}; duplicados por key: {dup_k.count()}; por llave natural: {dup_n.count()}; calidad: {cal}")
    print(f"[p2.2] tickets: {r['tickets']}; sin mes del DOS: {r['sin_mes']}; desempates: {r['desempates']} ({time.time()-t0:.1f} s)")
    for row in out.groupBy('etapa', 'estado_analitico').count().orderBy('etapa', 'estado_analitico').collect():
        print(f"[p2.2] {row['etapa']} | {row['estado_analitico']} | {row['count']}")

if __name__ == '__main__':
    main()

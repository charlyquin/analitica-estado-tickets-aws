import io, json, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import pytest
import api_tickets as A

ENV = {'BUCKET_ANALITICA': 'bucket-prueba', 'TABLA_CACHE': 'cache-prueba', 'SALIDA_ATHENA': 's3://bucket-prueba/athena-results/api/'}
PUNTERO = {'version': 'v20990101_01', 'corte': '2099-01-01', 'publicado_utc': '2099-01-02T00:00:00Z'}

class Reloj:
    def __init__(self): self.t = 1000.0
    def __call__(self): return self.t

class S3:
    def __init__(self): self.lecturas = 0; self.doc = dict(PUNTERO)
    def get_object(self, Bucket, Key):
        self.lecturas += 1; return {'Body': io.BytesIO(json.dumps(self.doc).encode())}

class Dynamo:
    def __init__(self): self.items = {}
    def get_item(self, TableName, Key): 
        i = self.items.get(Key['clave']['S']); return {'Item': i} if i else {}
    def put_item(self, TableName, Item): self.items[Item['clave']['S']] = Item

class Athena:
    def __init__(self, filas, estados=('RUNNING', 'SUCCEEDED')):
        self.filas, self.estados, self.llamadas = filas, list(estados), []
    def start_query_execution(self, **kw): self.llamadas.append(kw); self.i = 0; return {'QueryExecutionId': 'q1'}
    def get_query_execution(self, QueryExecutionId):
        s = self.estados[min(self.i, len(self.estados) - 1)]; self.i += 1
        return {'QueryExecution': {'Status': {'State': s}}}
    def stop_query_execution(self, QueryExecutionId): pass
    def get_query_results(self, **kw):
        return {'ResultSet': {'Rows': [{'Data': [{'VarCharValue': v} for v in f]} for f in self.filas]}}

def srv(filas=None, env=None, **kw):
    filas = filas or [['etapa', 'tickets'], ['CODING', '13'], ['HISTORY', '237']]
    return A.Servicios(A.config({**ENV, **(env or {})}), S3(), Dynamo(), Athena(filas, **kw), reloj=Reloj(), dormir=lambda s: None)

def ev(ruta, qs=None, headers=None):
    return {'rawPath': ruta, 'queryStringParameters': qs, 'headers': headers or {}, 'requestContext': {'http': {'method': 'GET'}}}

def cuerpo(r): return json.loads(r['body'])

def test_fallo_y_acierto_de_cache():
    s = srv(); e = ev('/v1/conteos', {'dos_year': '2026', 'agrupar': 'etapa'})
    r1 = cuerpo(A.atender(s, e)); r2 = cuerpo(A.atender(s, e))
    assert r1['cache'] == 'miss' and r2['cache'] == 'hit'
    assert r1['total'] == r2['total'] == 250 and r1['filas'][0] == {'etapa': 'CODING', 'tickets': 13}
    assert len(s.athena.llamadas) == 1

def test_sql_con_parametros_y_sin_valores_en_el_texto():
    s = srv(); A.atender(s, ev('/v1/conteos', {'dos_year': '2026', 'etapa': 'RCM PROCESS', 'agrupar': 'mes_dos,etapa'}))
    q = s.athena.llamadas[0]
    assert 'RCM' not in q['QueryString'] and '2026' not in q['QueryString']
    assert q['ExecutionParameters'] == ["'v20990101_01'", "'2026'", "'RCM PROCESS'"]
    assert 'GROUP BY mes_dos, etapa' in q['QueryString']

@pytest.mark.parametrize('qs,estado', [
    ({}, 400), ({'dos_year': '26'}, 400), ({'dos_year': '2026', 'etapa': "x' OR '1'='1"}, 400),
    ({'dos_year': '2026', 'agrupar': 'tickets'}, 400), ({'dos_year': '2026', 'otro': '1'}, 400),
    ({'dos_year': '2026', 'mes_dos': '2026-13'}, 400)])
def test_filtros_no_validos(qs, estado):
    s = srv(); r = A.atender(s, ev('/v1/conteos', qs))
    assert r['statusCode'] == estado and not s.athena.llamadas

def test_la_clave_cambia_con_la_version():
    s = srv(); e = ev('/v1/conteos', {'dos_year': '2026'})
    A.atender(s, e); s.s3.doc['version'] = 'v20990102_01'; s.reloj.t += 61
    r = cuerpo(A.atender(s, e))
    assert r['cache'] == 'miss' and r['version'] == 'v20990102_01' and len(s.athena.llamadas) == 2

def test_puntero_en_memoria_60_s():
    s = srv(); A.atender(s, ev('/v1/version')); A.atender(s, ev('/v1/version'))
    assert s.s3.lecturas == 1
    s.reloj.t += 61; A.atender(s, ev('/v1/version')); assert s.s3.lecturas == 2

def test_entrada_vencida_no_se_sirve():
    s = srv(env={'TTL_SEGUNDOS': '10'}); e = ev('/v1/conteos', {'dos_year': '2026'})
    A.atender(s, e); s.reloj.t += 11
    assert cuerpo(A.atender(s, e))['cache'] == 'miss'

def test_alcance_de_practicas():
    s = srv(env={'PRACTICAS_PERMITIDAS': 'XA,XB'})
    assert A.atender(s, ev('/v1/conteos', {'dos_year': '2026', 'practica': 'ZZ'}))['statusCode'] == 403
    A.atender(s, ev('/v1/conteos', {'dos_year': '2026'}))
    q = s.athena.llamadas[0]
    assert 'practica IN (?, ?)' in q['QueryString'] and q['ExecutionParameters'][-2:] == ["'XA'", "'XB'"]

def test_token():
    s = srv(env={'TOKEN_API': 'secreto-de-prueba'})
    assert A.atender(s, ev('/v1/version'))['statusCode'] == 401
    assert A.atender(s, ev('/v1/version', headers={'x-api-token': 'secreto-de-prueba'}))['statusCode'] == 200

def test_error_de_athena_no_expone_detalles():
    s = srv(estados=('FAILED',)); r = A.atender(s, ev('/v1/conteos', {'dos_year': '2026'}))
    assert r['statusCode'] == 502 and cuerpo(r) == {'error': 'no se pudo obtener el conteo'}
    assert not s.ddb.items

def test_version_y_ruta_desconocida():
    s = srv()
    assert cuerpo(A.atender(s, ev('/v1/version'))) == PUNTERO
    assert A.atender(s, ev('/v2/otra'))['statusCode'] == 404

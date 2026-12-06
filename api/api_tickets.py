"""Lambda de P3.5: API de conteos para el dashboard, con caché en DynamoDB y consulta a Athena si falta.

Rutas (HTTP API de API Gateway, formato de evento 2.0):
  GET /v1/version   -> versión vigente, fecha de corte y momento de publicación (del puntero vigente.json).
  GET /v1/conteos   -> suma de tickets de ticket_status_monthly en la versión vigente.
      Filtros: dos_year (obligatorio), practica, facility, mes_dos, etapa, estado.
      agrupar: lista separada por comas de practica, facility, mes_dos, etapa, estado_analitico.

Recorrido de /v1/conteos:
  1. Lee el puntero s3://BUCKET_ANALITICA/curated/_publicacion/vigente.json (se guarda en memoria 60 s).
  2. Valida los filtros con expresiones estrictas y aplica el alcance de prácticas permitido.
  3. Calcula la clave = SHA-256 de versión, alcance, filtros y agrupación normalizados, y la busca en DynamoDB.
  4. Si falta, consulta Athena con parámetros de ejecución (sin concatenar valores en el SQL), guarda la
     respuesta con expiración (atributo TTL «expira») y la devuelve.
Al publicar una versión nueva cambia la clave, de modo que nunca se sirve un conteo de otra versión.

Variables de entorno:
  BUCKET_ANALITICA, TABLA_CACHE, SALIDA_ATHENA (s3://…/athena-results/api/)
  opcionales: CLAVE_PUNTERO (curated/_publicacion/vigente.json), BASE_ATHENA (analitica),
  GRUPO_ATHENA (primary), TTL_SEGUNDOS (86400), PRACTICAS_PERMITIDAS (* o lista con comas),
  TOKEN_API (si se define, se exige en la cabecera x-api-token).
"""
import hashlib, hmac, json, os, re, time

FILTROS = {  # parámetro de la URL -> (columna, expresión válida)
    'dos_year': ('dos_year', r'\d{4}'),
    'practica': ('practica', r'[A-Z0-9]{2,10}'),
    'facility': ('facility', r'[A-Za-z0-9 ._\-]{1,60}'),
    'mes_dos': ('mes_dos', r'\d{4}-(0[1-9]|1[0-2])'),
    'etapa': ('etapa', r'[A-Za-z0-9 _\-]{1,40}'),
    'estado': ('estado_analitico', r'[A-Za-z0-9 _\-]{1,40}'),
}
AGRUPABLES = ('practica', 'facility', 'mes_dos', 'etapa', 'estado_analitico')
PUNTERO_SEGUNDOS = 60


class ErrorCliente(Exception):
    """Error en la solicitud (respuesta 400 o 403)."""
    def __init__(self, mensaje, estado=400):
        super().__init__(mensaje); self.estado = estado


def config(env=None):
    env = os.environ if env is None else env
    permitidas = env.get('PRACTICAS_PERMITIDAS', '*').strip()
    return {
        'bucket': env['BUCKET_ANALITICA'], 'tabla': env['TABLA_CACHE'], 'salida': env['SALIDA_ATHENA'],
        'puntero': env.get('CLAVE_PUNTERO', 'curated/_publicacion/vigente.json'),
        'base': env.get('BASE_ATHENA', 'analitica'), 'grupo': env.get('GRUPO_ATHENA', 'primary'),
        'ttl': int(env.get('TTL_SEGUNDOS', '86400')),
        'alcance': None if permitidas == '*' else sorted({p.strip() for p in permitidas.split(',') if p.strip()}),
        'token': env.get('TOKEN_API') or None,
    }


def validar(params, alcance):
    """Devuelve (filtros {columna: valor}, agrupar [columnas]) o lanza ErrorCliente."""
    params = params or {}
    desconocidos = set(params) - set(FILTROS) - {'agrupar'}
    if desconocidos:
        raise ErrorCliente('parámetros no admitidos: ' + ', '.join(sorted(desconocidos)))
    if not params.get('dos_year'):
        raise ErrorCliente('falta dos_year')
    filtros = {}
    for nombre, (columna, patron) in FILTROS.items():
        valor = params.get(nombre)
        if valor is None or valor == '':
            continue
        if not re.fullmatch(patron, valor):
            raise ErrorCliente(f'valor no válido en {nombre}')
        filtros[columna] = valor
    agrupar = []
    for c in (params.get('agrupar') or '').split(','):
        c = c.strip()
        if not c:
            continue
        if c not in AGRUPABLES:
            raise ErrorCliente(f'no se puede agrupar por {c}')
        if c not in agrupar:
            agrupar.append(c)
    if alcance is not None and 'practica' in filtros and filtros['practica'] not in alcance:
        raise ErrorCliente('práctica fuera del alcance', 403)
    return filtros, agrupar


def clave(version, alcance, filtros, agrupar):
    base = json.dumps({'v': version, 'a': alcance, 'f': filtros, 'g': agrupar}, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(base.encode()).hexdigest()


def sql(version, alcance, filtros, agrupar):
    """Sentencia con marcadores ? y la lista de parámetros de ejecución (cadenas entre comillas simples)."""
    condiciones, valores = ['"version" = ?'], [version]
    for columna in ('dos_year', 'practica', 'facility', 'mes_dos', 'etapa', 'estado_analitico'):
        if columna in filtros:
            condiciones.append(f'{columna} = ?'); valores.append(filtros[columna])
    if alcance is not None and 'practica' not in filtros:
        if not alcance:
            raise ErrorCliente('sin prácticas en el alcance', 403)
        condiciones.append('practica IN (' + ', '.join('?' * len(alcance)) + ')'); valores += alcance
    columnas = ', '.join(agrupar)
    texto = (f'SELECT {columnas + ", " if agrupar else ""}sum(tickets) AS tickets '
             f'FROM ticket_status_monthly WHERE {" AND ".join(condiciones)}')
    if agrupar:
        texto += f' GROUP BY {columnas} ORDER BY {columnas}'
    for v in valores:  # defensa adicional: los valores ya pasaron por las expresiones de validar()
        assert "'" not in v
    return texto, [f"'{v}'" for v in valores]


class Servicios:
    """Acceso a S3, DynamoDB y Athena (se sustituye por dobles en las pruebas)."""
    def __init__(self, cfg, s3, ddb, athena, reloj=time.time, dormir=time.sleep):
        self.cfg, self.s3, self.ddb, self.athena, self.reloj, self.dormir = cfg, s3, ddb, athena, reloj, dormir
        self._puntero, self._leido = None, 0.0

    def puntero(self):
        if self._puntero is None or self.reloj() - self._leido > PUNTERO_SEGUNDOS:
            cuerpo = self.s3.get_object(Bucket=self.cfg['bucket'], Key=self.cfg['puntero'])['Body'].read()
            self._puntero, self._leido = json.loads(cuerpo), self.reloj()
        return self._puntero

    def leer_cache(self, k):
        item = self.ddb.get_item(TableName=self.cfg['tabla'], Key={'clave': {'S': k}}).get('Item')
        if not item or int(item['expira']['N']) <= int(self.reloj()):  # TTL borra con retraso
            return None
        return json.loads(item['respuesta']['S'])

    def guardar_cache(self, k, respuesta, version):
        self.ddb.put_item(TableName=self.cfg['tabla'], Item={
            'clave': {'S': k}, 'version': {'S': version},
            'respuesta': {'S': json.dumps(respuesta, ensure_ascii=False)},
            'expira': {'N': str(int(self.reloj()) + self.cfg['ttl'])}})

    def athena_consulta(self, texto, parametros, limite=25.0):
        qid = self.athena.start_query_execution(
            QueryString=texto, ExecutionParameters=parametros, WorkGroup=self.cfg['grupo'],
            QueryExecutionContext={'Database': self.cfg['base']},
            ResultConfiguration={'OutputLocation': self.cfg['salida']})['QueryExecutionId']
        inicio, espera = self.reloj(), 0.1
        while True:
            estado = self.athena.get_query_execution(QueryExecutionId=qid)['QueryExecution']['Status']
            if estado['State'] == 'SUCCEEDED':
                break
            if estado['State'] in ('FAILED', 'CANCELLED'):
                raise RuntimeError(f"Athena {estado['State']}: {estado.get('StateChangeReason', '')}")
            if self.reloj() - inicio > limite:
                self.athena.stop_query_execution(QueryExecutionId=qid)
                raise TimeoutError('Athena no respondió a tiempo')
            self.dormir(espera); espera = min(espera * 2, 1.0)
        filas, token = [], None
        while True:
            kw = {'QueryExecutionId': qid, 'MaxResults': 1000, **({'NextToken': token} if token else {})}
            r = self.athena.get_query_results(**kw)
            filas += [[c.get('VarCharValue') for c in f['Data']] for f in r['ResultSet']['Rows']]
            token = r.get('NextToken')
            if not token:
                break
        return filas[0], filas[1:]  # cabecera y datos


def conteos(srv, params, t0=None):
    t0 = srv.reloj() if t0 is None else t0
    cfg = srv.cfg
    filtros, agrupar = validar(params, cfg['alcance'])
    p = srv.puntero()
    version = p['version']
    k = clave(version, cfg['alcance'], filtros, agrupar)
    respuesta = srv.leer_cache(k)
    origen = 'hit'
    if respuesta is None:
        origen = 'miss'
        cabecera, datos = srv.athena_consulta(*sql(version, cfg['alcance'], filtros, agrupar))
        filas = []
        for d in datos:
            fila = dict(zip(cabecera, d))
            fila['tickets'] = int(fila['tickets'] or 0)
            filas.append(fila)
        respuesta = {'version': version, 'corte': p.get('corte'), 'filtros': filtros, 'agrupar': agrupar,
                     'filas': filas, 'total': sum(f['tickets'] for f in filas)}
        srv.guardar_cache(k, respuesta, version)
    return {**respuesta, 'cache': origen, 'ms': round((srv.reloj() - t0) * 1000)}


def responder(estado, cuerpo):
    return {'statusCode': estado, 'headers': {'content-type': 'application/json; charset=utf-8',
                                              'cache-control': 'no-store'},
            'body': json.dumps(cuerpo, ensure_ascii=False)}


def atender(srv, evento):
    t0 = srv.reloj()  # 'ms' cubre toda la solicitud: token, puntero, caché y Athena
    ruta = evento.get('rawPath', '')
    metodo = evento.get('requestContext', {}).get('http', {}).get('method', 'GET')
    try:
        token = srv.cfg['token']
        if token:
            recibido = (evento.get('headers') or {}).get('x-api-token', '')
            if not hmac.compare_digest(recibido.encode(), token.encode()):
                return responder(401, {'error': 'no autorizado'})
        if metodo != 'GET':
            return responder(405, {'error': 'método no admitido'})
        if ruta.endswith('/v1/version'):
            p = srv.puntero()
            return responder(200, {k: p.get(k) for k in ('version', 'corte', 'publicado_utc')})
        if ruta.endswith('/v1/conteos'):
            r = conteos(srv, evento.get('queryStringParameters'), t0)
            print(f"[p3.5] cache={r['cache']} ms={r['ms']} filas={len(r['filas'])} version={r['version']}")
            return responder(200, r)
        return responder(404, {'error': 'ruta no encontrada'})
    except ErrorCliente as e:
        return responder(e.estado, {'error': str(e)})
    except Exception as e:  # sin detalles internos hacia el cliente
        print(f'[p3.5] error {type(e).__name__}: {e}')
        return responder(502, {'error': 'no se pudo obtener el conteo'})


def _crear_servicios():
    import boto3
    return Servicios(config(), boto3.client('s3'), boto3.client('dynamodb'), boto3.client('athena'))

# En Lambda, boto3 y los clientes se crean en la fase de inicio (fuera de la primera solicitud):
# crearlos dentro del handler sumaba unos 3 s a la primera invocación de cada entorno.
_SRV = _crear_servicios() if os.environ.get('AWS_LAMBDA_FUNCTION_NAME') else None

def handler(evento, contexto):
    global _SRV
    if _SRV is None:
        _SRV = _crear_servicios()
    return atender(_SRV, evento)

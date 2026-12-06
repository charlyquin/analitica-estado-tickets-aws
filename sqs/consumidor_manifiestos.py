"""Lambda de P3.1: consumidor de los avisos de S3 en SQS que persiste manifiestos incrementales.

Cada invocación recibe un lote de mensajes de la cola (SQS Standard, con entrega al menos una vez y sin
orden garantizado). Por cada objeto JSON nuevo bajo raw/ guarda una referencia (bucket, key, size, e_tag,
last_modified = eventTime del aviso) y escribe el lote como un manifiesto JSON Lines en
  s3://BUCKET_ANALITICA/manifests/incremental/pendiente/fecha=AAAA-MM-DD/lote-<hash>.jsonl
ANTES de devolver el control. Solo si la escritura termina bien la Lambda responde sin fallos y SQS borra
los mensajes; si falla, los mensajes vuelven a la cola y, tras varios intentos, a la cola de mensajes fallidos.

- El nombre del manifiesto es un hash de los identificadores de los mensajes: repetir el mismo lote
  sobrescribe el mismo archivo (idempotente).
- Los duplicados entre lotes, o entre el inventario y los avisos, se eliminan en el job por key (D17, D21).
- El aviso s3:TestEvent que S3 envía al configurar la notificación se ignora.
- Las claves llegan codificadas como URL en el aviso (los espacios como +): se decodifican.

Variables de entorno: BUCKET_ANALITICA y, opcional, PREFIJO_MANIFIESTOS (por defecto manifests/incremental/pendiente/).
"""
import datetime, hashlib, json, os, urllib.parse

def referencias(cuerpo):
    """Devuelve las referencias de un mensaje de SQS (cuerpo = texto JSON del aviso de S3)."""
    try:
        aviso = json.loads(cuerpo)
    except (TypeError, ValueError):
        raise ValueError('mensaje que no es JSON')
    if aviso.get('Event') == 's3:TestEvent':
        return []
    salida = []
    for r in aviso.get('Records', []):
        if not str(r.get('eventName', '')).startswith('ObjectCreated'):
            continue
        s3 = r['s3']; obj = s3['object']
        key = urllib.parse.unquote_plus(obj['key'])
        if not (key.startswith('raw/') and key.endswith('.json')):
            continue
        salida.append({'bucket': s3['bucket']['name'], 'key': key, 'size': obj.get('size'),
                       'e_tag': obj.get('eTag'), 'last_modified': r['eventTime'],
                       'sequencer': obj.get('sequencer')})
    return salida

def manifiesto(mensajes):
    """mensajes: lista de dicts con messageId y body. Devuelve (refs, ids_mal_formados)."""
    refs, malos = [], []
    for m in mensajes:
        try:
            refs.extend(referencias(m['body']))
        except (ValueError, KeyError):
            malos.append(m['messageId'])
    return refs, malos

def nombre(mensajes, prefijo):
    h = hashlib.sha256('\n'.join(sorted(m['messageId'] for m in mensajes)).encode()).hexdigest()[:16]
    fechas = sorted(m.get('attributes', {}).get('SentTimestamp', '') for m in mensajes)
    ts = int(fechas[0]) / 1000 if fechas and fechas[0] else 0
    dia = datetime.datetime.fromtimestamp(ts, datetime.timezone.utc).strftime('%Y-%m-%d') if ts else 'sin-fecha'
    return f'{prefijo}fecha={dia}/lote-{h}.jsonl'

def procesar(evento, s3, bucket, prefijo):
    mensajes = evento.get('Records', [])
    refs, malos = manifiesto(mensajes)
    buenos = [m for m in mensajes if m['messageId'] not in malos]
    resumen = {'mensajes': len(mensajes), 'referencias': len(refs), 'mal_formados': len(malos), 'manifiesto': None}
    if refs:
        key = nombre(buenos, prefijo)
        cuerpo = ''.join(json.dumps(r, ensure_ascii=False) + '\n' for r in refs).encode()
        s3.put_object(Bucket=bucket, Key=key, Body=cuerpo, ContentType='application/x-ndjson')
        resumen['manifiesto'] = key
    print('[p3.1] ' + json.dumps(resumen, ensure_ascii=False))
    # Los mal formados se devuelven como fallo: SQS los reintenta y acaban en la cola de mensajes fallidos.
    return {'batchItemFailures': [{'itemIdentifier': i} for i in malos]}

def handler(evento, contexto):
    import boto3
    return procesar(evento, boto3.client('s3'), os.environ['BUCKET_ANALITICA'],
                    os.environ.get('PREFIJO_MANIFIESTOS', 'manifests/incremental/pendiente/'))

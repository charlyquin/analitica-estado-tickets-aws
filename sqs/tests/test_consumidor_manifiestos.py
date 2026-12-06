"""Pruebas del consumidor de P3.1 con avisos de S3 sintéticos (sin AWS)."""
import json, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import consumidor_manifiestos as C

def aviso(key, evento='ObjectCreated:Put', t='2026-12-06T20:00:00.000Z', bucket='bkt-eventos'):
    return json.dumps({'Records': [{'eventName': evento, 'eventTime': t,
        's3': {'bucket': {'name': bucket}, 'object': {'key': key, 'size': 1200, 'eTag': 'abc', 'sequencer': '01'}}}]})

def msg(i, body, ts='1796587200000'):
    return {'messageId': f'm{i}', 'body': body, 'attributes': {'SentTimestamp': ts}}

class S3:
    def __init__(self, falla=False): self.obj = {}; self.falla = falla
    def put_object(self, Bucket, Key, Body, ContentType):
        if self.falla: raise RuntimeError('S3 no disponible')
        self.obj[(Bucket, Key)] = Body.decode()

def test_lote_normal_escribe_un_manifiesto():
    s3 = S3(); ev = {'Records': [msg(1, aviso('raw/XA-1/2026/12/06/aaaaaaaaaaaa.json')), msg(2, aviso('raw/XA-2/2026/12/06/bbbbbbbbbbbb.json'))]}
    r = C.procesar(ev, s3, 'bkt-analitica', 'manifests/incremental/pendiente/')
    assert r == {'batchItemFailures': []}
    (b, k), = s3.obj; filas = [json.loads(l) for l in s3.obj[(b, k)].splitlines()]
    assert b == 'bkt-analitica' and k.startswith('manifests/incremental/pendiente/fecha=2026-12-06/lote-') and k.endswith('.jsonl')
    assert [f['key'] for f in filas] == ['raw/XA-1/2026/12/06/aaaaaaaaaaaa.json', 'raw/XA-2/2026/12/06/bbbbbbbbbbbb.json']
    assert filas[0]['last_modified'] == '2026-12-06T20:00:00.000Z' and filas[0]['bucket'] == 'bkt-eventos'

def test_mismo_lote_mismo_nombre():
    ev = {'Records': [msg(2, aviso('raw/XA-2/x.json')), msg(1, aviso('raw/XA-1/x.json'))]}
    s1, s2 = S3(), S3(); C.procesar(ev, s1, 'b', 'p/'); ev['Records'].reverse(); C.procesar(ev, s2, 'b', 'p/')
    assert list(s1.obj) == list(s2.obj)

def test_testevent_y_otros_prefijos_se_ignoran():
    s3 = S3(); test = json.dumps({'Service': 'Amazon S3', 'Event': 's3:TestEvent', 'Bucket': 'bkt-eventos'})
    ev = {'Records': [msg(1, test), msg(2, aviso('otros/x.json')), msg(3, aviso('raw/XA-1/x.txt')),
                      msg(4, aviso('raw/XA-1/x.json', evento='ObjectRemoved:Delete'))]}
    assert C.procesar(ev, s3, 'b', 'p/') == {'batchItemFailures': []} and s3.obj == {}

def test_clave_codificada_se_decodifica():
    assert C.referencias(aviso('raw/UNKNOWN/2026/12/06/a+b%3Dc.json'))[0]['key'] == 'raw/UNKNOWN/2026/12/06/a b=c.json'

def test_mensaje_mal_formado_vuelve_a_la_cola():
    s3 = S3(); ev = {'Records': [msg(1, 'no es json'), msg(2, aviso('raw/XA-1/x.json'))]}
    r = C.procesar(ev, s3, 'b', 'p/')
    assert r == {'batchItemFailures': [{'itemIdentifier': 'm1'}]} and len(s3.obj) == 1

def test_si_falla_s3_no_se_confirma_nada():
    import pytest
    with pytest.raises(RuntimeError):
        C.procesar({'Records': [msg(1, aviso('raw/XA-1/x.json'))]}, S3(falla=True), 'b', 'p/')

import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import coordinador as C

class Ocupado(Exception): pass
class S3:
    def __init__(self, keys): self.keys = keys
    def list_objects_v2(self, **kw): return {'Contents': [{'Key': k} for k in self.keys]} if self.keys else {}
class Glue:
    class exceptions: ConcurrentRunsExceededException = Ocupado
    def __init__(self, ocupado=False): self.ocupado, self.llamadas = ocupado, 0
    def start_job_run(self, JobName):
        self.llamadas += 1
        if self.ocupado: raise Ocupado()
        return {'JobRunId': 'jr_1'}

P = 'manifests/incremental/pendiente/'
def test_sin_pendientes_no_arranca():
    g = Glue(); assert C.coordinar(S3([]), g, 'b', P, 'j')['accion'] == 'nada' and g.llamadas == 0
def test_con_pendientes_arranca():
    g = Glue(); r = C.coordinar(S3([P + 'fecha=2026-12-06/lote-1.jsonl']), g, 'b', P, 'j')
    assert r == {'accion': 'arrancado', 'pendientes': 1, 'job_run': 'jr_1'}
def test_ignora_otros_archivos():
    assert C.coordinar(S3([P + 'nota.txt']), Glue(), 'b', P, 'j')['accion'] == 'nada'
def test_job_en_curso():
    assert C.coordinar(S3([P + 'x.jsonl']), Glue(ocupado=True), 'b', P, 'j')['accion'] == 'en_curso'

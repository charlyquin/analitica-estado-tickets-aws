"""Lambda de P3.2: coordinador horario de la carga incremental.

EventBridge Scheduler la invoca cada hora. Si hay manifiestos en manifests/incremental/pendiente/,
arranca el job de Glue de la carga incremental; si no, termina sin coste de Glue (un job de Glue
factura al menos un minuto aunque no tenga nada que hacer). Si el job ya está en marcha, no arranca
otro: los manifiestos que lleguen mientras tanto se procesan en la siguiente hora.

Variables de entorno: BUCKET_ANALITICA, JOB_INCREMENTAL y, opcional, PREFIJO_PENDIENTE.
"""
import json, os

def pendientes(s3, bucket, prefijo):
    r = s3.list_objects_v2(Bucket=bucket, Prefix=prefijo, MaxKeys=50)
    return [o['Key'] for o in r.get('Contents', []) if o['Key'].endswith('.jsonl')]

def coordinar(s3, glue, bucket, prefijo, job):
    p = pendientes(s3, bucket, prefijo)
    if not p:
        res = {'accion': 'nada', 'pendientes': 0}
    else:
        try:
            run = glue.start_job_run(JobName=job)['JobRunId']
            res = {'accion': 'arrancado', 'pendientes': len(p), 'job_run': run}
        except glue.exceptions.ConcurrentRunsExceededException:
            res = {'accion': 'en_curso', 'pendientes': len(p)}
    print('[p3.2] ' + json.dumps(res))
    return res

def handler(evento, contexto):
    import boto3
    return coordinar(boto3.client('s3'), boto3.client('glue'), os.environ['BUCKET_ANALITICA'],
                     os.environ.get('PREFIJO_PENDIENTE', 'manifests/incremental/pendiente/'),
                     os.environ['JOB_INCREMENTAL'])

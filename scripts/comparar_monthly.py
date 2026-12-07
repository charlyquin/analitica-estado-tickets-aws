"""P4.2/P4.3: compara el Parquet de ticket_status_monthly (job de Glue) con conteos_esperados.csv (referencia independiente).

Uso: python3 comparar_monthly.py DIR_PARQUET CONTEOS_ESPERADOS_CSV
Compara el número de tickets por práctica, facility, mes del DOS, etapa y estado analítico. Requiere pyarrow.
"""
import argparse, csv, sys
import pyarrow.dataset as ds

CLAVES = ['practica', 'facility', 'mes_dos', 'etapa', 'estado_analitico']

def main():
    ap = argparse.ArgumentParser(); ap.add_argument('parquet'); ap.add_argument('esperado'); a = ap.parse_args()
    filas = ds.dataset(a.parquet, format='parquet', partitioning='hive').to_table().to_pylist()
    job = {}
    for f in filas:
        k = tuple('' if f.get(c) is None else str(f.get(c)) for c in CLAVES); job[k] = job.get(k, 0) + int(f['tickets'])
    ref = {tuple(r[c] for c in CLAVES): int(r['tickets']) for r in csv.DictReader(open(a.esperado, newline=''))}
    solo_job = set(job) - set(ref); solo_ref = set(ref) - set(job)
    dif = [k for k in set(job) & set(ref) if job[k] != ref[k]]
    print(f'filas job: {len(filas)} (combinaciones {len(job)}, tickets {sum(job.values())}); '
          f'filas referencia: {len(ref)} (tickets {sum(ref.values())})')
    print(f'solo en el job: {len(solo_job)}; solo en la referencia: {len(solo_ref)}; conteos distintos: {len(dif)}')
    return 0 if not (solo_job or solo_ref or dif) else 1

if __name__ == '__main__':
    sys.exit(main())

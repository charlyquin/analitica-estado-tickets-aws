#!/usr/bin/env python3
"""
Genera un inventario sintético con la misma estructura que el reporte Parquet de Amazon S3 Inventory
(bucket, key, size, last_modified_date, e_tag) y su manifest.json, para probar los scripts sin datos reales.

Las claves siguen el patrón raw/<SIN>/<año>/<mes>/<día>/<hash>.json. Los SIN, prefijos y buckets son inventados:
  - prefijos XA, XB, XC y QZ (los del catálogo de datos_ejemplo/)
  - prefijo ZZ, que no está en el catálogo (sirve para probar fuera_de_catalogo)
  - algunas claves con otro formato, que el manifiesto debe descartar

Uso:
  python3 scripts/generar_datos_sinteticos.py --out datos/sintetico --semilla 42
"""
import argparse, datetime as dt, hashlib, json, os, random

import pyarrow as pa
import pyarrow.parquet as pq

BUCKET = "bucket-eventos-ejemplo"
PREFIJOS = {"XA": 40, "XB": 25, "XC": 10, "QZ": 5, "ZZ": 3}   # SIN por prefijo
ESQUEMA = pa.schema([
    pa.field("bucket", pa.string(), nullable=False),
    pa.field("key", pa.string(), nullable=False),
    pa.field("size", pa.int64()),
    pa.field("last_modified_date", pa.timestamp("ms", tz="UTC")),
    pa.field("e_tag", pa.string()),
])


def md5(p):
    return hashlib.md5(open(p, "rb").read()).hexdigest()


def generar(semilla=42):
    rnd = random.Random(semilla)
    inicio = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
    filas = []
    for pref, n_sin in PREFIJOS.items():
        for i in range(n_sin):
            sin = f"{pref}{rnd.randint(100000, 999999)}"
            t = inicio + dt.timedelta(days=rnd.randint(0, 300), minutes=rnd.randint(0, 1439))
            for _ in range(rnd.randint(1, 8)):               # varios eventos por ticket
                t += dt.timedelta(hours=rnd.randint(1, 240))
                h = hashlib.sha1(f"{sin}{t.isoformat()}{rnd.random()}".encode()).hexdigest()
                filas.append({
                    "bucket": BUCKET,
                    "key": f"raw/{sin}/{t:%Y/%m/%d}/{h}.json",
                    "size": rnd.randint(400, 2500),
                    "last_modified_date": t.replace(microsecond=rnd.randint(0, 999) * 1000),
                    "e_tag": hashlib.md5(h.encode()).hexdigest(),
                })
    for extra in ("raw/", "raw/XA000001/notas.txt", "otros/XA000001/2026/01/01/a.json"):
        filas.append({"bucket": BUCKET, "key": extra, "size": 0,
                      "last_modified_date": inicio, "e_tag": hashlib.md5(extra.encode()).hexdigest()})
    rnd.shuffle(filas)
    return filas


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="datos/sintetico")
    ap.add_argument("--semilla", type=int, default=42)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    filas = generar(a.semilla)
    nombre = "inventario-sintetico.parquet"
    ruta = os.path.join(a.out, nombre)
    pq.write_table(pa.Table.from_pylist(filas, schema=ESQUEMA), ruta, compression="snappy")
    manifiesto = {
        "sourceBucket": BUCKET,
        "destinationBucket": "arn:aws:s3:::bucket-inventario-ejemplo",
        "version": "2016-11-30",
        "creationTimestamp": str(int(dt.datetime(2026, 11, 1, tzinfo=dt.timezone.utc).timestamp() * 1000)),
        "fileFormat": "Parquet",
        "fileSchema": "message s3.inventory { required binary bucket (STRING); required binary key (STRING); "
                      "optional int64 size; optional int64 last_modified_date (TIMESTAMP(MILLIS,true)); optional binary e_tag (STRING);}",
        "files": [{"key": f"{BUCKET}/inventario/data/{nombre}", "size": os.path.getsize(ruta), "MD5checksum": md5(ruta)}],
    }
    json.dump(manifiesto, open(os.path.join(a.out, "manifest.json"), "w", encoding="utf-8"), indent=2)
    print(f"Escrito: {ruta} ({len(filas)} filas)\nEscrito: {os.path.join(a.out, 'manifest.json')}")


if __name__ == "__main__":
    main()

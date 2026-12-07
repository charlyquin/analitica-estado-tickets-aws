#!/usr/bin/env python3
"""
Convierte el catálogo de prácticas (CSV) en la dimensión dim_practica en Parquet, con esquema tipado,
validaciones y la estructura de carpetas con partición Hive que leen Glue y Athena:

  <out>/reference/dim_practica/snapshot_date=AAAA-MM-DD/dim_practica.parquet
  <out>/reference/dim_practica_csv/snapshot_date=AAAA-MM-DD/dim_practica.csv   (copia legible)

La copia CSV va en una carpeta hermana y no junto al Parquet: Athena y Spark leen todos los archivos
de la ubicación de una tabla, y un CSV dentro de la carpeta del Parquet rompe las consultas.

`snapshot_date` va solo en la ruta (partición), no dentro del archivo, para evitar columnas duplicadas en Athena.

Uso (desde la raíz del repositorio, con el entorno virtual activado):
  python3 scripts/catalogo_a_parquet.py --csv datos_ejemplo/catalogo_practicas.csv \
      --snapshot 2026-01-15 --out datos
"""
import argparse, csv, datetime as dt, hashlib, os, re, shutil, sys

import pyarrow as pa
import pyarrow.parquet as pq

ESQUEMA = pa.schema([
    pa.field("id_practica", pa.int32(), nullable=False),
    pa.field("titulo_practica", pa.string(), nullable=False),
    pa.field("prefix_record", pa.string(), nullable=False),
    pa.field("activa", pa.bool_(), nullable=False),
    pa.field("id_region", pa.int32(), nullable=True),
    pa.field("origen", pa.string(), nullable=True),
])


def leer_env(ruta=".env"):
    v = {}
    if os.path.isfile(ruta):
        for linea in open(ruta, encoding="utf-8"):
            linea = linea.strip()
            if linea and not linea.startswith("#") and "=" in linea:
                k, x = linea.split("=", 1); v[k.strip()] = x.strip().strip('"')
    return v


def md5(p):
    return hashlib.md5(open(p, "rb").read()).hexdigest()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--csv", required=True)
    ap.add_argument("--snapshot", default=dt.date.today().isoformat(), help="fecha de captura AAAA-MM-DD")
    ap.add_argument("--out", default="datos", help="carpeta raíz local donde se crea reference/…")
    a = ap.parse_args()
    dt.date.fromisoformat(a.snapshot)

    filas = list(csv.DictReader(open(a.csv, encoding="utf-8")))
    errores, datos = [], {f.name: [] for f in ESQUEMA}
    vistos_pref, vistos_id = {}, {}
    for n, r in enumerate(filas, start=2):
        try:
            idp = int(r["id_practica"])
        except (KeyError, ValueError):
            errores.append(f"línea {n}: id_practica no numérico ({r.get('id_practica')!r})"); continue
        pref = (r.get("prefix_record") or "").strip().upper()
        tit = (r.get("titulo_practica") or "").strip()
        act = (r.get("activa") or "").strip()
        reg = (r.get("id_region") or "").strip()
        if not re.fullmatch(r"[A-Z]{2,3}", pref):
            errores.append(f"línea {n}: prefix_record vacío o inválido ({pref!r})")
        if pref in vistos_pref:
            errores.append(f"línea {n}: prefix_record {pref} duplicado (también en la línea {vistos_pref[pref]})")
        if idp in vistos_id:
            errores.append(f"línea {n}: id_practica {idp} duplicado (también en la línea {vistos_id[idp]})")
        if not tit:
            errores.append(f"línea {n}: titulo_practica vacío")
        if act not in ("0", "1", "true", "false", "True", "False"):
            errores.append(f"línea {n}: activa debe ser 0/1 ({act!r})")
        if reg and not reg.isdigit():
            errores.append(f"línea {n}: id_region no numérico ({reg!r})")
        vistos_pref[pref] = n; vistos_id[idp] = n
        datos["id_practica"].append(idp); datos["titulo_practica"].append(tit); datos["prefix_record"].append(pref)
        datos["activa"].append(act in ("1", "true", "True")); datos["id_region"].append(int(reg) if reg.isdigit() else None)
        datos["origen"].append((r.get("origen") or "").strip() or None)
    if errores:
        print("Validación fallida:\n  " + "\n  ".join(errores)); sys.exit(1)

    tabla = pa.table(datos, schema=ESQUEMA).sort_by("id_practica")
    rel = f"reference/dim_practica/snapshot_date={a.snapshot}"
    carpeta = os.path.join(a.out, rel)
    os.makedirs(carpeta, exist_ok=True)
    pq_path = os.path.join(carpeta, "dim_practica.parquet")
    pq.write_table(tabla, pq_path, compression="snappy")
    rel_csv = f"reference/dim_practica_csv/snapshot_date={a.snapshot}"
    carpeta_csv = os.path.join(a.out, rel_csv)
    os.makedirs(carpeta_csv, exist_ok=True)
    csv_path = os.path.join(carpeta_csv, "dim_practica.csv")
    shutil.copyfile(a.csv, csv_path)
    viejo = os.path.join(carpeta, "dim_practica.csv")
    if os.path.isfile(viejo):
        print(f"Aviso: {viejo} es de una versión anterior; bórralo para que la carpeta del Parquet solo tenga el Parquet.")

    leida = pq.ParquetFile(pq_path).read()   # read_table infiere la partición snapshot_date de la ruta (pyarrow >= 21)
    assert leida.schema.equals(ESQUEMA) and leida.num_rows == len(filas)
    activas = sum(datos["activa"])
    print(f"Validación correcta: {len(filas)} prácticas ({activas} activas, {len(filas) - activas} inactivas), prefix_record e id_practica únicos.")
    tam = f"{os.path.getsize(pq_path):,}".replace(",", ".")
    print(f"Parquet: {pq_path}  ({tam} B, MD5 {md5(pq_path)})")
    print(f"CSV:     {csv_path}  (MD5 {md5(csv_path)})")
    print("Esquema:\n  " + "\n  ".join(f"{f.name}: {f.type}{'' if f.nullable else ' (no nulo)'}" for f in ESQUEMA))
    env = leer_env()
    perfil = os.environ.get("AWS_PROFILE") or env.get("AWS_PROFILE", "default")
    bucket = os.environ.get("S3_BUCKET_ANALITICA") or env.get("S3_BUCKET_ANALITICA", "<bucket-analitica>")
    print("\nPara subirlo (requiere permiso de escritura en el bucket de análisis):")
    print(f'  aws s3 cp --profile "{perfil}" "{pq_path}" "s3://{bucket}/{rel}/dim_practica.parquet"')
    print(f'  aws s3 cp --profile "{perfil}" "{csv_path}" "s3://{bucket}/{rel_csv}/dim_practica.csv"')
    print(f'  aws s3 ls --profile "{perfil}" --recursive "s3://{bucket}/reference/"')


if __name__ == "__main__":
    main()

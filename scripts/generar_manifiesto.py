#!/usr/bin/env python3
"""
Genera un manifiesto de carga histórica a partir del reporte Parquet de S3 Inventory.

Un manifiesto es la lista explícita de objetos JSON que leerá un job de Glue. Se guarda en dos archivos:

  <out>/<id>/entries.jsonl   una línea por objeto: bucket, key, size, e_tag, last_modified (UTC), prefijo
  <out>/<id>/meta.json       qué inventario se usó, el filtro aplicado, totales, periodo y MD5 de entries.jsonl

`last_modified` se conserva porque desempata eventos con el mismo DATE OF TRANSACTION.
Son obligatorios el Parquet del inventario, su manifest.json (hora del snapshot y MD5 declarado por AWS)
y el catálogo dim_practica (validación de prefijos). Si falta alguno, o el MD5 no coincide, se detiene.
Las claves contienen el SIN, así que la salida va en datos/ (fuera de Git). El resumen que se imprime
(y el de --resumen-md) va enmascarado: no incluye SIN ni claves.

Uso (desde la raíz del repositorio, con el entorno virtual activado):
  # Una práctica (prefijo XA)
  python3 scripts/generar_manifiesto.py --inventario datos/inventario.parquet --manifest-json datos/manifest.json \
      --catalogo datos/reference/dim_practica/snapshot_date=2026-01-15/dim_practica.parquet --prefijos XA --id hist_XA
  # Todo el inventario
  python3 scripts/generar_manifiesto.py ... --todo --id hist_todo
"""
import argparse, collections, datetime as dt, hashlib, json, os, re, sys

import pyarrow.parquet as pq

PATRON = re.compile(r"^raw/(?P<sin>[A-Za-z]+[^/]*)/(?P<y>\d{4})/(?P<m>\d{2})/(?P<d>\d{2})/[^/]+\.json$")


def md5(p):
    h = hashlib.md5()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def prefijo(sin):
    return re.match(r"[A-Za-z]+", sin).group(0).upper()


def leer_catalogo(ruta):
    if ruta.endswith(".parquet"):
        t = pq.read_table(ruta, columns=["prefix_record"])
        return set(t.column("prefix_record").to_pylist())
    import csv
    return {r["prefix_record"] for r in csv.DictReader(open(ruta, encoding="utf-8"))}


def miles(n):
    return f"{n:,}".replace(",", ".")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--inventario", required=True, help="reporte Parquet de S3 Inventory")
    ap.add_argument("--manifest-json", default="manifest.json", help="manifest.json del inventario (snapshot y MD5); obligatorio")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--prefijos", help="prefijos de práctica separados por comas, p. ej. XA o XA,XB")
    g.add_argument("--todo", action="store_true", help="todos los objetos JSON del inventario")
    ap.add_argument("--catalogo", required=True,
                    help="catálogo dim_practica (.parquet o .csv con prefix_record); obligatorio")
    ap.add_argument("--id", required=True, help="identificador del manifiesto, p. ej. hist_XA")
    ap.add_argument("--out", default="datos/manifiestos/historico")
    ap.add_argument("--resumen-md", help="escribe además un resumen enmascarado en Markdown")
    a = ap.parse_args()

    if not re.fullmatch(r"[A-Za-z0-9_.-]+", a.id):
        sys.exit("--id solo admite letras, números, '_', '-' y '.'")

    # 1. Inventario y su manifest.json
    for ruta, que in ((a.inventario, "el reporte Parquet del inventario"),
                      (a.manifest_json, "el manifest.json del inventario"),
                      (a.catalogo, "el catálogo dim_practica")):
        if not os.path.isfile(ruta):
            sys.exit(f"ERROR: no se encuentra {que}: {ruta}")
    try:
        mj = json.load(open(a.manifest_json, encoding="utf-8"))
        snap = dt.datetime.fromtimestamp(int(mj["creationTimestamp"]) / 1000, dt.timezone.utc)
    except (ValueError, KeyError, TypeError) as e:
        sys.exit(f"ERROR: manifest.json no es válido o no tiene creationTimestamp ({e})")
    nombre = os.path.basename(a.inventario)
    entrada = next((f for f in mj.get("files", []) if f.get("key", "").endswith("/" + nombre)), None)
    if entrada is None:
        sys.exit(f"ERROR: manifest.json no lista el archivo {nombre}; ¿es el manifest.json de otro inventario?")
    md5_decl = entrada.get("MD5checksum")
    if not md5_decl:
        sys.exit(f"ERROR: manifest.json no declara el MD5 de {nombre}")
    md5_inv = md5(a.inventario)
    if md5_decl != md5_inv:
        sys.exit(f"ERROR: el MD5 del inventario ({md5_inv}) no coincide con el de manifest.json ({md5_decl})")

    t = pq.read_table(a.inventario, columns=["bucket", "key", "size", "last_modified_date", "e_tag"])
    filas = t.to_pylist()

    # 2. Filtro
    quiero = None if a.todo else {p.strip().upper() for p in a.prefijos.split(",") if p.strip()}
    catalogo = leer_catalogo(a.catalogo)
    if not catalogo:
        sys.exit(f"ERROR: el catálogo {a.catalogo} está vacío o no tiene la columna prefix_record")
    if quiero:
        faltan = quiero - catalogo
        if faltan:
            sys.exit(f"ERROR: prefijos que no están en el catálogo: {sorted(faltan)}")

    entradas, descartadas = [], collections.Counter()
    for r in filas:
        m = PATRON.match(r["key"])
        if not m:
            descartadas["clave con formato no esperado"] += 1
            continue
        p = prefijo(m["sin"])
        if quiero is not None and p not in quiero:
            continue
        lm = r["last_modified_date"]
        entradas.append({
            "bucket": r["bucket"], "key": r["key"], "size": r["size"],
            "e_tag": r["e_tag"],
            "last_modified": lm.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{lm.microsecond // 1000:03d}Z",
            "prefijo": p, "sin": m["sin"], "fecha_ruta": f"{m['y']}-{m['m']}-{m['d']}",
        })
    if not entradas:
        sys.exit("ERROR: el filtro no devuelve ningún objeto")

    # Orden determinista: mismo inventario y filtro -> mismo archivo y mismo MD5
    entradas.sort(key=lambda e: (e["prefijo"], e["sin"], e["last_modified"], e["key"]))
    claves = [e["key"] for e in entradas]
    if len(set(claves)) != len(claves):
        sys.exit("ERROR: claves duplicadas en el inventario")

    # 3. Escritura
    carpeta = os.path.join(a.out, a.id)
    os.makedirs(carpeta, exist_ok=True)
    ruta_e = os.path.join(carpeta, "entries.jsonl")
    with open(ruta_e, "w", encoding="utf-8") as f:
        for e in entradas:
            f.write(json.dumps({k: e[k] for k in ("bucket", "key", "size", "e_tag", "last_modified", "prefijo")},
                               ensure_ascii=False, separators=(",", ":")) + "\n")

    por_pref = collections.Counter(e["prefijo"] for e in entradas)
    sin_por_pref = collections.defaultdict(set)
    for e in entradas:
        sin_por_pref[e["prefijo"]].add(e["sin"])
    desconocidos = sorted(set(por_pref) - catalogo)
    meta = {
        "id": a.id,
        "tipo": "historico",
        "origen": {
            "inventario": os.path.basename(a.inventario),
            "inventario_md5": md5_inv,
            "snapshot_utc": snap.isoformat(),
        },
        "filtro": {"prefijos": sorted(quiero) if quiero else "todos"},
        "objetos": len(entradas),
        "bytes": sum(e["size"] or 0 for e in entradas),
        "sin_distintos": len({e["sin"] for e in entradas}),
        "prefijos": len(por_pref),
        "prefijos_fuera_de_catalogo": desconocidos,
        "periodo_last_modified_utc": [min(e["last_modified"] for e in entradas),
                                      max(e["last_modified"] for e in entradas)],
        "periodo_fecha_ruta": [min(e["fecha_ruta"] for e in entradas), max(e["fecha_ruta"] for e in entradas)],
        "descartadas": dict(descartadas),
        "entries_md5": md5(ruta_e),
        "generado_utc": dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat(),
    }
    json.dump(meta, open(os.path.join(carpeta, "meta.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=2)

    # 4. Resumen enmascarado (sin SIN ni claves)
    lin = [
        f"# Manifiesto {a.id}",
        "",
        f"- Inventario: `{meta['origen']['inventario']}` (MD5 `{md5_inv}`), snapshot {meta['origen']['snapshot_utc']}",
        f"- Filtro: {', '.join(meta['filtro']['prefijos']) if quiero else 'todos los objetos JSON'}",
        f"- Objetos: {miles(meta['objetos'])} · bytes: {miles(meta['bytes'])} · SIN distintos: {miles(meta['sin_distintos'])} · prefijos: {meta['prefijos']}",
        f"- Periodo por `last_modified` (UTC): {meta['periodo_last_modified_utc'][0]} → {meta['periodo_last_modified_utc'][1]}",
        f"- Periodo por fecha de la ruta (DOT local): {meta['periodo_fecha_ruta'][0]} → {meta['periodo_fecha_ruta'][1]}",
        f"- Prefijos fuera del catálogo: {', '.join(desconocidos) if desconocidos else 'ninguno'}",
        f"- Claves descartadas: {sum(descartadas.values())}",
        f"- `entries.jsonl` MD5: `{meta['entries_md5']}`",
        "",
        "| Prefijo | Objetos | SIN |",
        "|---|---|---|",
    ] + [f"| {p} | {miles(n)} | {miles(len(sin_por_pref[p]))} |" for p, n in por_pref.most_common()]
    texto = "\n".join(lin) + "\n"
    print(texto)
    print(f"Escrito: {ruta_e}\nEscrito: {os.path.join(carpeta, 'meta.json')}")
    if a.resumen_md:
        os.makedirs(os.path.dirname(a.resumen_md) or ".", exist_ok=True)
        open(a.resumen_md, "w", encoding="utf-8").write("---\ntipo: adjunto\n---\n" + texto)
        print(f"Escrito: {a.resumen_md}")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""
Visor de la estructura de un archivo Parquet (p. ej. el reporte de S3 Inventory).

Muestra en la terminal: propiedades (tamaño, filas, columnas, row groups, compresión,
created_by), esquema Arrow y Parquet, row groups, estadísticas por columna y primeras filas.

Con --out guarda además la evidencia en Markdown:
  <out>/estructura_parquet.md   tablas en Markdown 
  <out>/salida_terminal.txt     la misma salida que en la terminal
La evidencia SIEMPRE se guarda enmascarada (SIN y hash ocultos, e_tag truncado).

Uso:
  python3 scripts/ver_parquet.py ARCHIVO.parquet [--filas 5] [--enmascarar] [--sin-estadisticas]
                                [--out salidas/parquet]
"""
import argparse, datetime as dt, hashlib, os, re, sys

import pyarrow.parquet as pq
import pyarrow.compute as pc


def enmascarar_clave(key):
    p = str(key).split("/")
    if len(p) == 6 and p[0] == "raw":
        m = re.match(r"[A-Za-z]+", p[1])
        p[1] = (m.group(0) if m else "") + "-***"
        p[5] = "********.json"
    return "/".join(p)


def tipo_parquet(col):
    lt = str(col.logical_type)
    if lt in ("None", ""):
        return col.physical_type
    if lt.startswith("Timestamp"):
        u = re.search(r"timeUnit=(\w+)", lt)
        u = {"milliseconds": "ms", "microseconds": "us", "nanoseconds": "ns"}.get(u.group(1), u.group(1)) if u else ""
        lt = f"TIMESTAMP {u}" + (", UTC" if "isAdjustedToUTC=true" in lt else "")
    return f"{col.physical_type} ({lt})"


def miles(n):
    return f"{n:,}".replace(",", ".")


def md5(path):
    h = hashlib.md5()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def tabla_txt(cab, filas):
    filas = [[str(c) for c in f] for f in filas]
    anchos = [max([len(str(h))] + [len(f[i]) for f in filas]) for i, h in enumerate(cab)]
    sep = "+-" + "-+-".join("-" * a for a in anchos) + "-+"
    out = [sep, "| " + " | ".join(str(h).ljust(a) for h, a in zip(cab, anchos)) + " |", sep]
    out += ["| " + " | ".join(c.ljust(a) for c, a in zip(f, anchos)) + " |" for f in filas]
    return "\n".join(out + [sep])


def tabla_md(cab, filas):
    esc = lambda c: str(c).replace("|", "\\|")
    out = ["| " + " | ".join(map(esc, cab)) + " |", "|" + "---|" * len(cab)]
    return "\n".join(out + ["| " + " | ".join(esc(c) for c in f) + " |" for f in filas])


def analizar(pf, archivo, filas_muestra, enmascarar, estadisticas, tabla_arrow):
    """Devuelve una lista de secciones (titulo, cabecera, filas)."""
    md = pf.metadata
    arrow = pf.schema_arrow
    comp = sorted({md.row_group(r).column(c).compression for r in range(md.num_row_groups) for c in range(md.num_columns)})
    S = [("Propiedades", ["Propiedad", "Valor"], [
        ["Tamaño del archivo", f"{miles(os.path.getsize(archivo))} B"],
        ["Filas", miles(md.num_rows)],
        ["Columnas", md.num_columns],
        ["Row groups", md.num_row_groups],
        ["Compresión", ", ".join(comp)],
        ["Versión de formato", md.format_version],
        ["Creado por (created_by)", md.created_by],
    ])]
    S.append(("Esquema", ["#", "Columna", "Tipo Arrow", "Tipo Parquet", "Requerido"],
              [[i, f.name, f.type, tipo_parquet(pf.schema.column(i)), "sí" if not f.nullable else "no"] for i, f in enumerate(arrow)]))
    S.append(("Row groups", ["Row group", "Filas", "Bytes (sin comprimir)", "Bytes (comprimido)"],
              [[r, miles(md.row_group(r).num_rows), miles(md.row_group(r).total_byte_size),
                miles(sum(md.row_group(r).column(c).total_compressed_size for c in range(md.num_columns)))]
               for r in range(md.num_row_groups)]))
    filas = []
    for r in range(md.num_row_groups):
        g = md.row_group(r)
        for c in range(g.num_columns):
            cc = g.column(c)
            filas.append([r, cc.path_in_schema, ", ".join(cc.encodings), "sí" if cc.has_dictionary_page else "no",
                          cc.dictionary_page_offset if cc.has_dictionary_page else "-", cc.data_page_offset,
                          miles(cc.total_uncompressed_size), miles(cc.total_compressed_size), cc.compression])
    S.append(("Codificación y páginas de diccionario",
              ["Row group", "Columna", "Codificaciones", "Diccionario", "Offset diccionario", "Offset datos",
               "Bytes (sin comprimir)", "Bytes (comprimido)", "Compresión"], filas))
    if estadisticas:
        filas = []
        for f in arrow:
            col = tabla_arrow.column(f.name)
            try:
                mm = pc.min_max(col).as_py(); mn, mx = mm["min"], mm["max"]
            except Exception:
                mn = mx = "-"
            if enmascarar and f.name == "key":
                mn, mx = enmascarar_clave(mn), enmascarar_clave(mx)
            if enmascarar and f.name == "e_tag":
                mn = mx = "(oculto)"
            try:
                dist = miles(pc.count_distinct(col).as_py())
            except Exception:
                dist = "-"
            filas.append([f.name, miles(col.null_count), dist, mn, mx])
        S.append(("Estadísticas por columna", ["Columna", "Nulos", "Distintos", "Mínimo", "Máximo"], filas))
    if filas_muestra:
        cab = list(arrow.names)
        filas = []
        for r in tabla_arrow.slice(0, filas_muestra).to_pylist():
            if enmascarar:
                if "key" in r: r["key"] = enmascarar_clave(r["key"])
                if r.get("e_tag"): r["e_tag"] = str(r["e_tag"])[:6] + "…"
            filas.append([r[c] for c in cab])
        S.append((f"Primeras {filas_muestra} filas" + (" (enmascaradas)" if enmascarar else ""), cab, filas))
    return S


def texto(nombre, S):
    out = [f"Archivo: {nombre}"]
    for t, cab, filas in S:
        out += ["", f"[{t}]", tabla_txt(cab, filas)]
    return "\n".join(out) + "\n"


def main():
    ap = argparse.ArgumentParser(description="Visor de estructura de un archivo Parquet")
    ap.add_argument("archivo")
    ap.add_argument("--filas", type=int, default=5, help="filas de muestra (0 para no mostrar)")
    ap.add_argument("--enmascarar", action="store_true", help="enmascara SIN, hash y e_tag en la terminal")
    ap.add_argument("--sin-estadisticas", action="store_true")
    ap.add_argument("--out", help="carpeta donde guardar la evidencia (estructura_parquet.md y salida_terminal.txt)")
    a = ap.parse_args()
    if not os.path.isfile(a.archivo):
        sys.exit(f"No existe el archivo: {a.archivo}")

    pf = pq.ParquetFile(a.archivo)
    estad = not a.sin_estadisticas
    t = pf.read() if (estad or a.filas) else None
    nombre = os.path.basename(a.archivo)

    print("\n" + texto(nombre, analizar(pf, a.archivo, a.filas, a.enmascarar, estad, t)))

    if a.out:
        os.makedirs(a.out, exist_ok=True)
        S = analizar(pf, a.archivo, a.filas, True, estad, t)   # la evidencia siempre va enmascarada
        txt = texto(nombre, S)
        open(os.path.join(a.out, "salida_terminal.txt"), "w", encoding="utf-8").write(txt)
        ahora = dt.datetime.now().strftime("%Y-%m-%d %H:%M")
        L = ["---", "tipo: adjunto", f"generado: {ahora}", f"archivo: \"{nombre}\"", "---",
             f"# Estructura del Parquet `{nombre}`", "",
             f"Generado con `scripts/ver_parquet.py` el {ahora}. MD5 del archivo: `{md5(a.archivo)}`. "
             "Muestra enmascarada: SIN y hash ocultos, e_tag truncado.", ""]
        for tt, cab, filas in S:
            L += [f"## {tt}", "", tabla_md(cab, filas), ""]
        L += ["## Salida de la terminal", "", "```text", txt.rstrip(), "```", ""]
        open(os.path.join(a.out, "estructura_parquet.md"), "w", encoding="utf-8").write("\n".join(L))
        print(f"Evidencia guardada en: {a.out}/estructura_parquet.md y salida_terminal.txt")


if __name__ == "__main__":
    main()

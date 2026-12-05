#!/usr/bin/env python3
"""
Visualiza la estructura del reporte Parquet de Amazon S3 Inventory (evidencia del TFM).

Genera, en la carpeta de salida:
  - resumen.md                 esquema, metadatos Parquet, verificación con manifest.json y métricas
  - muestra_anonimizada.csv    10 filas con el SIN y el hash enmascarados
  - metricas.json              métricas en formato máquina
  - fig1_esquema.png           tabla del esquema (columna, tipo Arrow, tipo Parquet, nulos)
  - fig2_objetos_por_practica.png
  - fig3_objetos_por_mes.png
  - fig4_tamano_objetos.png
  - fig5_objetos_por_hora_utc.png

Uso (desde la raíz del repositorio):
  python3 -m pip install -r scripts/requirements.txt
  python3 scripts/inventario_parquet.py \
      --parquet datos/inventario.parquet \
      --manifest datos/manifest.json \
      --out salidas/inventario
"""
import argparse, collections, datetime as dt, hashlib, json, os, re, statistics

import pyarrow.parquet as pq
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

# Estilo: una sola serie, un tono, ejes y rejilla discretos.
AZUL = "#257de0"
TEXTO = "#191919"
TEXTO_2 = "#666666"
REJILLA = "#e6e6e6"
plt.rcParams.update({
    "font.size": 10, "text.color": TEXTO, "axes.labelcolor": TEXTO_2,
    "axes.edgecolor": REJILLA, "xtick.color": TEXTO_2, "ytick.color": TEXTO_2,
    "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": REJILLA, "grid.linewidth": 0.8,
    "axes.axisbelow": True, "figure.dpi": 150, "savefig.bbox": "tight",
})
MESES = ["ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"]


def miles(n):
    return f"{n:,}".replace(",", ".")


def md5(path):
    h = hashlib.md5()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def prefijo(sin):
    m = re.match(r"[A-Za-z]+", sin)
    return m.group(0) if m else "?"


def anonimizar_clave(key):
    # raw/<SIN>/<año>/<mes>/<día>/<hash>.json -> raw/<PREFIJO>-***/<año>/<mes>/<día>/********.json
    p = key.split("/")
    if len(p) == 6:
        p[1] = prefijo(p[1]) + "-***"
        p[5] = "********.json"
    return "/".join(p)


def titulo(ax, t, sub):
    ax.set_title(t, loc="left", fontsize=12, fontweight="bold", color=TEXTO, pad=18)
    ax.text(0, 1.02, sub, transform=ax.transAxes, fontsize=9, color=TEXTO_2)


def fuente(fig):
    fig.text(0.01, -0.07, "Fuente: reporte de Amazon S3 Inventory.",
             fontsize=8, color=TEXTO_2)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--parquet", required=True)
    ap.add_argument("--manifest")
    ap.add_argument("--out", required=True)
    ap.add_argument("--top", type=int, default=15, help="prácticas a mostrar en la figura 2")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)

    pf = pq.ParquetFile(a.parquet)
    meta = pf.metadata
    tabla = pf.read()
    filas = tabla.to_pylist()

    # ---------- Esquema y metadatos ----------
    esquema = []
    for i, campo in enumerate(tabla.schema):
        col = pf.schema.column(i)
        lt = str(col.logical_type)
        if lt.startswith("Timestamp"):
            unidad = re.search(r"timeUnit=(\w+)", lt)
            lt = "TIMESTAMP " + {"milliseconds": "ms", "microseconds": "us", "nanoseconds": "ns"}.get(unidad.group(1), unidad.group(1)) if unidad else "TIMESTAMP"
            lt += ", UTC" if "isAdjustedToUTC=true" in str(col.logical_type) else ""
        esquema.append({
            "columna": campo.name,
            "tipo_arrow": str(campo.type),
            "tipo_parquet": col.physical_type + ("" if lt in ("None", "") else f" ({lt})"),
            "requerido": not campo.nullable,
            "nulos": tabla.column(i).null_count,
        })
    rg = meta.row_group(0) if meta.num_row_groups else None
    compresion = sorted({rg.column(i).compression for i in range(rg.num_columns)}) if rg else []

    # ---------- Manifest ----------
    verif = None
    if a.manifest:
        man = json.load(open(a.manifest, encoding="utf-8"))
        f0 = man["files"][0]
        local = md5(a.parquet)
        verif = {
            "bucket_origen": man.get("sourceBucket"),
            "bucket_destino": man.get("destinationBucket"),
            "formato": man.get("fileFormat"),
            "creado_utc": dt.datetime.fromtimestamp(int(man["creationTimestamp"]) / 1000, dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "md5_manifest": f0.get("MD5checksum"),
            "md5_local": local,
            "tamano_manifest": f0.get("size"),
            "tamano_local": os.path.getsize(a.parquet),
        }
        verif["integridad_ok"] = (verif["md5_manifest"] == local and verif["tamano_manifest"] == verif["tamano_local"])

    # ---------- Métricas ----------
    partes = [r["key"].split("/") for r in filas]
    tam = [r["size"] for r in filas]
    lm = [r["last_modified_date"] for r in filas]
    por_pref = collections.Counter(prefijo(p[1]) for p in partes)
    por_mes = collections.Counter(f"{p[2]}-{p[3]}" for p in partes)
    por_hora = collections.Counter(x.hour for x in lm)
    desajuste = sum(1 for p, x in zip(partes, lm) if x.date() != dt.date(int(p[2]), int(p[3]), int(p[4])))
    m = {
        "objetos": len(filas), "bytes": sum(tam),
        "tamano_min": min(tam), "tamano_media": round(statistics.mean(tam)), "tamano_mediana": statistics.median(tam), "tamano_max": max(tam),
        "last_modified_min": min(lm).isoformat(), "last_modified_max": max(lm).isoformat(),
        "sin_distintos": len({p[1] for p in partes}), "practicas": len(por_pref),
        "clave_6_niveles_pct": round(100 * sum(len(p) == 6 for p in partes) / len(partes), 1),
        "fecha_ruta_distinta_last_modified": desajuste,
        "por_practica": dict(por_pref.most_common()), "por_mes": dict(sorted(por_mes.items())),
        "parquet": {"filas": meta.num_rows, "row_groups": meta.num_row_groups, "columnas": meta.num_columns,
                    "creado_por": meta.created_by, "version_formato": meta.format_version, "compresion": compresion},
        "manifest": verif,
    }
    json.dump(m, open(os.path.join(a.out, "metricas.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=2, default=str)

    # ---------- Muestra anonimizada ----------
    with open(os.path.join(a.out, "muestra_anonimizada.csv"), "w", encoding="utf-8") as f:
        f.write("bucket,key,size,last_modified_date,e_tag\n")
        for r in filas[:: max(1, len(filas) // 10)][:10]:
            f.write(f'{r["bucket"]},{anonimizar_clave(r["key"])},{r["size"]},{r["last_modified_date"].strftime("%Y-%m-%d %H:%M:%S")},{r["e_tag"][:6]}…\n')

    # ---------- Figura 1: esquema ----------
    fig, ax = plt.subplots(figsize=(10, 2.4)); ax.axis("off")
    cab = ["Columna", "Tipo Arrow", "Tipo Parquet", "Requerido", "Nulos"]
    cuerpo = [[e["columna"], e["tipo_arrow"], e["tipo_parquet"], "sí" if e["requerido"] else "no", miles(e["nulos"])] for e in esquema]
    t = ax.table(cellText=cuerpo, colLabels=cab, loc="center", cellLoc="left", colLoc="left", colWidths=[0.2, 0.22, 0.32, 0.12, 0.08])
    t.auto_set_font_size(False); t.set_fontsize(9); t.scale(1, 1.5)
    for (fi, co), c in t.get_celld().items():
        c.set_edgecolor(REJILLA)
        if fi == 0:
            c.set_text_props(fontweight="bold", color=TEXTO); c.set_facecolor("#f5f5f5")
    ax.set_title(f"Esquema del reporte de S3 Inventory · {miles(meta.num_rows)} filas, {meta.num_row_groups} row group(s), compresión {', '.join(compresion)}",
                 loc="left", fontsize=10, fontweight="bold", color=TEXTO)
    fuente(fig); fig.savefig(os.path.join(a.out, "fig1_esquema.png")); plt.close(fig)

    # ---------- Figura 2: por práctica ----------
    top = por_pref.most_common(a.top)
    otras = sum(por_pref.values()) - sum(v for _, v in top)
    etiquetas = [k for k, _ in top] + ([f"Otras ({len(por_pref) - len(top)})"] if otras else [])
    valores = [v for _, v in top] + ([otras] if otras else [])
    fig, ax = plt.subplots(figsize=(8, 5))
    y = range(len(valores))[::-1]
    ax.barh(list(y), valores, color=AZUL, height=0.7)
    ax.set_yticks(list(y)); ax.set_yticklabels(etiquetas); ax.grid(axis="y", visible=False)
    for yi, v in zip(y, valores):
        ax.text(v + max(valores) * 0.01, yi, miles(v), va="center", fontsize=8, color=TEXTO)
    ax.set_xlabel("Objetos JSON")
    titulo(ax, "Objetos por prefijo de práctica", f"{miles(len(filas))} objetos en {len(por_pref)} prefijos")
    fuente(fig); fig.savefig(os.path.join(a.out, "fig2_objetos_por_practica.png")); plt.close(fig)

    # ---------- Figura 3: por mes ----------
    meses = sorted(por_mes)
    fig, ax = plt.subplots(figsize=(8, 3.8))
    ax.bar(range(len(meses)), [por_mes[k] for k in meses], color=AZUL, width=0.7)
    ax.set_xticks(range(len(meses))); ax.set_xticklabels([f"{MESES[int(k[5:]) - 1]}\n{k[:4]}" for k in meses])
    ax.grid(axis="x", visible=False); ax.set_ylabel("Objetos JSON")
    for i, k in enumerate(meses):
        ax.text(i, por_mes[k], miles(por_mes[k]), ha="center", va="bottom", fontsize=8, color=TEXTO)
    titulo(ax, "Objetos por mes de la ruta", f"Fecha de la clave raw/<SIN>/<año>/<mes>/…, {meses[0]} a {meses[-1]}")
    fuente(fig); fig.savefig(os.path.join(a.out, "fig3_objetos_por_mes.png")); plt.close(fig)

    # ---------- Figura 4: tamaños ----------
    fig, ax = plt.subplots(figsize=(8, 3.8))
    ax.hist(tam, bins=40, color=AZUL, edgecolor="white", linewidth=1)
    ax.axvline(m["tamano_mediana"], color=TEXTO_2, linewidth=1, linestyle="--")
    ax.text(m["tamano_mediana"] + 60, ax.get_ylim()[1] * 0.95, f"   mediana {miles(int(m['tamano_mediana']))} B", color=TEXTO_2, fontsize=8, va="top")
    ax.grid(axis="x", visible=False); ax.set_xlabel("Tamaño del objeto (bytes)"); ax.set_ylabel("Objetos")
    titulo(ax, "Distribución del tamaño de los objetos",
           f"Mín. {miles(m['tamano_min'])} B · media {miles(m['tamano_media'])} B · máx. {miles(m['tamano_max'])} B · total " + f"{m['bytes'] / 1e6:.1f}".replace(".", ",") + " MB")
    fuente(fig); fig.savefig(os.path.join(a.out, "fig4_tamano_objetos.png")); plt.close(fig)

    # ---------- Figura 5: por hora UTC ----------
    fig, ax = plt.subplots(figsize=(8, 3.8))
    ax.axvspan(-0.5, 4.5, color="#f0f0f0", zorder=0)
    ax.bar(range(24), [por_hora.get(h, 0) for h in range(24)], color=AZUL, width=0.7)
    ax.text(2, max(por_hora.values()) * 0.92, f"00–04 UTC\n{miles(desajuste)} objetos\ncon fecha de ruta\ndel día anterior",
            ha="center", va="top", fontsize=8, color=TEXTO_2)
    ax.set_xticks(range(0, 24, 2)); ax.set_xlim(-0.5, 23.5)
    ax.grid(axis="x", visible=False); ax.set_xlabel("Hora de last_modified_date (UTC)"); ax.set_ylabel("Objetos")
    titulo(ax, "Objetos por hora de llegada a S3 (UTC)", "La franja sombreada explica las discrepancias entre la fecha de la ruta y last_modified")
    fuente(fig); fig.savefig(os.path.join(a.out, "fig5_objetos_por_hora_utc.png")); plt.close(fig)

    # ---------- Resumen ----------
    L = ["# Resumen del reporte de S3 Inventory", "",
         f"Archivo: `{os.path.basename(a.parquet)}` · generado {dt.datetime.now().strftime('%Y-%m-%d %H:%M')}", "",
         "## Esquema", "", "| Columna | Tipo Arrow | Tipo Parquet | Requerido | Nulos |", "|---|---|---|---|---|"]
    L += [f"| `{e['columna']}` | {e['tipo_arrow']} | {e['tipo_parquet']} | {'sí' if e['requerido'] else 'no'} | {e['nulos']} |" for e in esquema]
    p = m["parquet"]
    L += ["", "## Metadatos Parquet", "", f"- Filas: {miles(p['filas'])} · row groups: {p['row_groups']} · columnas: {p['columnas']}",
          f"- Compresión: {', '.join(p['compresion'])} · versión de formato: {p['version_formato']}", f"- Creado por: `{p['creado_por']}`"]
    if verif:
        L += ["", "## Verificación con manifest.json", "",
              f"- Origen: `{verif['bucket_origen']}` → destino: `{verif['bucket_destino']}` · formato {verif['formato']} · generado {verif['creado_utc']}",
              f"- MD5 manifiesto `{verif['md5_manifest']}` · MD5 local `{verif['md5_local']}`",
              f"- Tamaño manifiesto {miles(verif['tamano_manifest'])} B · local {miles(verif['tamano_local'])} B",
              f"- **Integridad: {'correcta' if verif['integridad_ok'] else 'NO coincide'}**"]
    L += ["", "## Métricas", "",
          f"- Objetos: {miles(m['objetos'])} · bytes: {miles(m['bytes'])} · SIN distintos: {miles(m['sin_distintos'])} · prefijos: {m['practicas']}",
          f"- Claves con 6 niveles (`raw/<SIN>/<año>/<mes>/<día>/<hash>.json`): {str(m['clave_6_niveles_pct']).replace('.', ',')} %",
          f"- last_modified: {m['last_modified_min']} → {m['last_modified_max']}",
          f"- Fecha de ruta distinta de last_modified (UTC): {miles(desajuste)}",
          "", "## Muestra anonimizada", "", "Ver `muestra_anonimizada.csv` (SIN y hash enmascarados, e_tag truncado).", "",
          "## Figuras", ""]
    L += [f"![[{n}]]" for n in ["fig1_esquema.png", "fig2_objetos_por_practica.png", "fig3_objetos_por_mes.png", "fig4_tamano_objetos.png", "fig5_objetos_por_hora_utc.png"]]
    open(os.path.join(a.out, "resumen.md"), "w", encoding="utf-8").write("\n".join(L) + "\n")
    print(f"Listo: {a.out}" + ("" if not verif else f" · integridad {'OK' if verif['integridad_ok'] else 'FALLA'}"))


if __name__ == "__main__":
    main()

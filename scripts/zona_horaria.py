#!/usr/bin/env python3
"""
Confirma la zona horaria con la que el servicio construye la ruta raw/<SIN>/<año>/<mes>/<día>/.
Compara DATE OF TRANSACTION (dentro del JSON) con last_modified_date (UTC, del inventario).

1) Seleccionar la muestra (12 objetos: con y sin desajuste de fecha, en horario de verano de EE. UU. y fuera de él):
   python3 scripts/zona_horaria.py seleccionar --parquet datos/inventario.parquet --dir datos/muestra_zona_horaria
   -> escribe claves.csv y descargar.sh (comandos aws s3 cp). La carpeta datos/ queda fuera de Git.

2) Descargar los JSON (con credenciales de solo lectura):
   bash datos/muestra_zona_horaria/descargar.sh

3) Comparar y guardar la evidencia (enmascarada):
   python3 scripts/zona_horaria.py comparar --dir datos/muestra_zona_horaria --out salidas/zona_horaria
"""
import argparse, csv, datetime as dt, json, os, re, statistics, sys
from zoneinfo import ZoneInfo

U = dt.timezone.utc
INI_DST = dt.datetime(2026, 3, 8, 8, tzinfo=U)    # 2:00 CST -> CDT
FIN_DST = dt.datetime(2026, 11, 1, 7, tzinfo=U)   # 2:00 CDT -> CST
ZONAS = {"Este EE. UU.": "America/New_York", "Central EE. UU.": "America/Chicago", "Montaña EE. UU.": "America/Denver",
         "Pacífico EE. UU.": "America/Los_Angeles", "Colombia": "America/Bogota"}
RETRASO_MAX = dt.timedelta(minutes=10)   # tolerancia entre la transacción y la escritura en S3
FORMATOS = ["%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S",
            "%m/%d/%Y %H:%M:%S", "%m/%d/%Y %I:%M:%S %p", "%m/%d/%Y %H:%M", "%m/%d/%Y %I:%M %p",
            "%d/%m/%Y %H:%M:%S", "%Y/%m/%d %H:%M:%S"]


def mascara(key):
    p = key.split("/")
    if len(p) == 6:
        m = re.match(r"[A-Za-z]+", p[1]); p[1] = (m.group(0) if m else "") + "-***"; p[5] = "********.json"
    return "/".join(p)


def seleccionar(a):
    import pyarrow.parquet as pq
    filas = pq.read_table(a.parquet).to_pylist()
    for r in filas:
        y, m, d = map(int, r["key"].split("/")[2:5])
        r["desajuste"] = r["last_modified_date"].date() != dt.date(y, m, d)
        r["dst"] = INI_DST <= r["last_modified_date"] < FIN_DST
    grupos = [("desajuste", False, 4), ("desajuste", True, 4), ("normal", False, 2), ("normal", True, 2)]
    muestra = []
    for g, dst, n in grupos:
        cand = [r for r in filas if r["desajuste"] == (g == "desajuste") and r["dst"] == dst]
        paso = max(1, len(cand) // n)
        muestra += [dict(r, grupo=g) for r in cand[::paso][:n]]
    os.makedirs(a.dir, exist_ok=True)
    with open(os.path.join(a.dir, "claves.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(["bucket", "key", "last_modified_utc", "grupo", "horario_verano_eeuu", "archivo_local"])
        for i, r in enumerate(muestra, 1):
            w.writerow([r["bucket"], r["key"], r["last_modified_date"].strftime("%Y-%m-%dT%H:%M:%S"), r["grupo"], "sí" if r["dst"] else "no", f"{i:02d}.json"])
    with open(os.path.join(a.dir, "descargar.sh"), "w", encoding="utf-8") as f:
        f.write("#!/usr/bin/env bash\n# Descarga la muestra de JSON (solo lectura). El perfil se toma de AWS_PROFILE o del .env del proyecto.\nset -e\ncd \"$(dirname \"$0\")\"\n[ -f ../../.env ] && set -a && . ../../.env && set +a\nPERFIL=\"${AWS_PROFILE:-default}\"\n")
        for i, r in enumerate(muestra, 1):
            f.write(f'aws s3 cp --profile "$PERFIL" "s3://{r["bucket"]}/{r["key"]}" "{i:02d}.json"\n')
    print(f"{len(muestra)} objetos seleccionados en {a.dir} (claves.csv, descargar.sh)")


def buscar_fecha(o):
    if isinstance(o, dict):
        for k, v in o.items():
            if re.sub(r"[^a-z]", "", str(k).lower()) == "dateoftransaction":
                return v
        for v in o.values():
            x = buscar_fecha(v)
            if x is not None:
                return x
    elif isinstance(o, list):
        for v in o:
            x = buscar_fecha(v)
            if x is not None:
                return x
    return None


def buscar_origen(o):
    log = o.get("Log") if isinstance(o, dict) else None
    return (log or {}).get("ORIGIN") or o.get("ORIGIN") or o.get("Origin") or "-"


def parsear(s):
    s = str(s).strip()
    try:
        x = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
        return x
    except ValueError:
        pass
    for fmt in FORMATOS:
        try:
            return dt.datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def comparar(a):
    filas = list(csv.DictReader(open(os.path.join(a.dir, "claves.csv"), encoding="utf-8")))
    res = []
    for r in filas:
        p = os.path.join(a.dir, r["archivo_local"])
        lm = dt.datetime.fromisoformat(r["last_modified_utc"]).replace(tzinfo=U)
        f = {"key": mascara(r["key"]), "grupo": r["grupo"], "dst": r["horario_verano_eeuu"], "lm": lm.strftime("%Y-%m-%d %H:%M"),
             "dot": "-", "origen": "-", "desfase": "-", "zonas": [], "nota": ""}
        res.append(f)
        if not os.path.isfile(p):
            f["nota"] = "no descargado"; continue
        try:
            o = json.load(open(p, encoding="utf-8"))
        except Exception as e:
            f["nota"] = f"JSON ilegible: {e}"; continue
        f["origen"] = buscar_origen(o)
        val = buscar_fecha(o)
        if val is None:
            f["nota"] = "sin DATE OF TRANSACTION"; continue
        f["dot"] = str(val)
        x = parsear(val)
        if x is None:
            f["nota"] = "formato de fecha no reconocido"; continue
        if x.tzinfo is not None:
            f["nota"] = f"la fecha trae zona {x.strftime('%z')}"; x = x.replace(tzinfo=None)
        f["desfase"] = f"{(x - lm.replace(tzinfo=None)).total_seconds() / 3600:+.2f}"
        # zonas en las que la hora local de la transacción cae justo antes de last_modified
        for nombre, z in ZONAS.items():
            retraso = lm - x.replace(tzinfo=ZoneInfo(z)).astimezone(U)
            if dt.timedelta(0) <= retraso <= RETRASO_MAX:
                f["zonas"].append(nombre)
        if not f["zonas"]:
            f["nota"] = (f["nota"] + "; " if f["nota"] else "") + "ninguna zona encaja: llegada tardía a S3 o reproceso"
    cab = ["Clave (enmascarada)", "Grupo", "Verano EE. UU.", "Origen", "last_modified (UTC)", "DATE OF TRANSACTION", "Desfase (h)", "Zonas compatibles", "Nota"]
    tabla = ["| " + " | ".join(cab) + " |", "|" + "---|" * len(cab)]
    tabla += [f"| `{f['key']}` | {f['grupo']} | {f['dst']} | {f['origen']} | {f['lm']} | {f['dot']} | {f['desfase']} | {', '.join(f['zonas']) or '-'} | {f['nota']} |" for f in res]
    print("\n".join(tabla))
    validas = [f for f in res if f["zonas"]]
    comunes = set(ZONAS) if validas else set()
    for f in validas:
        comunes &= set(f["zonas"])
    atipicas = [f for f in res if f["desfase"] != "-" and not f["zonas"]]
    if not validas:
        concl = "No hay suficientes datos para concluir."
    elif comunes:
        concl = f"Todas las transacciones válidas encajan con una misma zona: **{', '.join(sorted(comunes))}**."
    else:
        cuenta = {}
        for f in validas:
            for z in f["zonas"]:
                cuenta[z] = cuenta.get(z, 0) + 1
        detalle = ", ".join(f"{z}: {n}" for z, n in sorted(cuenta.items(), key=lambda x: -x[1]))
        concl = ("**No hay una única zona horaria.** DATE OF TRANSACTION se registra en hora local sin indicar la zona, "
                 f"y las transacciones encajan con zonas distintas (con horario de verano). Objetos compatibles por zona: {detalle}.")
    if atipicas:
        concl += f" {len(atipicas)} objeto(s) no encajan con ninguna zona: llegaron a S3 con retraso (posible reproceso o carga tardía)."
    print("\n" + concl)
    if a.out:
        os.makedirs(a.out, exist_ok=True)
        ahora = dt.datetime.now().strftime("%Y-%m-%d %H:%M")
        md = ["---", "tipo: adjunto", f"generado: {ahora}", "---", "# Comparación DATE OF TRANSACTION vs last_modified", "",
              f"Generado con `scripts/zona_horaria.py comparar` el {ahora}. Desfase = DATE OF TRANSACTION − last_modified (UTC), en horas. "
              f"Una zona es compatible si, al interpretar DATE OF TRANSACTION en esa zona, la escritura en S3 ocurre entre 0 y {int(RETRASO_MAX.total_seconds() // 60)} minutos después.", "",
              "\n".join(tabla), "", "## Conclusión automática", "", concl, ""]
        open(os.path.join(a.out, "zona_horaria.md"), "w", encoding="utf-8").write("\n".join(md))
        print(f"\nEvidencia guardada en {a.out}/zona_horaria.md")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("seleccionar"); s.add_argument("--parquet", required=True); s.add_argument("--dir", required=True)
    c = sub.add_parser("comparar"); c.add_argument("--dir", required=True); c.add_argument("--out")
    a = ap.parse_args()
    seleccionar(a) if a.cmd == "seleccionar" else comparar(a)


if __name__ == "__main__":
    main()

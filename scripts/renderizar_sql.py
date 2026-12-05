#!/usr/bin/env python3
"""
Sustituye las variables ${NOMBRE} de una plantilla SQL por los valores del entorno o del archivo .env.
Falla si alguna variable no tiene valor, para no lanzar nunca una consulta con una ruta incompleta.

Uso:
  python3 scripts/renderizar_sql.py sql/athena/02_tabla_inventario.sql > /tmp/consulta.sql
"""
import os, re, sys

VARIABLE = re.compile(r"\$\{([A-Z][A-Z0-9_]*)\}")


def leer_env(ruta=".env"):
    v = {}
    if os.path.isfile(ruta):
        for linea in open(ruta, encoding="utf-8"):
            linea = linea.strip()
            if linea and not linea.startswith("#") and "=" in linea:
                k, x = linea.split("=", 1)
                v[k.strip()] = x.strip().strip('"')
    return v


def renderizar(texto, valores):
    faltan = sorted({m for m in VARIABLE.findall(texto) if not valores.get(m)})
    if faltan:
        raise KeyError("faltan variables: " + ", ".join(faltan))
    return VARIABLE.sub(lambda m: valores[m.group(1)], texto)


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    valores = {**leer_env(), **os.environ}
    try:
        sys.stdout.write(renderizar(open(sys.argv[1], encoding="utf-8").read(), valores))
    except KeyError as e:
        sys.exit(f"ERROR: {e.args[0]} (defínelas en .env o en el entorno)")


if __name__ == "__main__":
    main()

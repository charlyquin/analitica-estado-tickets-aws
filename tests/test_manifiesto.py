import json, os, shutil

import pyarrow.parquet as pq

from conftest import ejecutar


def manifiesto(datos, *filtro, id_="m"):
    out = datos["dir"] / "manifiestos"
    r = ejecutar("scripts/generar_manifiesto.py", "--inventario", datos["inventario"], "--manifest-json", datos["manifest"],
                 "--catalogo", datos["catalogo"], "--id", id_, "--out", str(out), *filtro)
    return r, out / id_


def test_todo_descarta_claves_con_otro_formato(datos):
    r, carpeta = manifiesto(datos, "--todo", id_="todo")
    assert r.returncode == 0, r.stderr
    meta = json.load(open(carpeta / "meta.json"))
    filas = pq.read_table(datos["inventario"]).num_rows
    assert meta["objetos"] == filas - 3
    assert sum(meta["descartadas"].values()) == 3
    assert meta["prefijos_fuera_de_catalogo"] == ["ZZ"]


def test_filtro_por_prefijo_y_orden_determinista(datos):
    r1, c1 = manifiesto(datos, "--prefijos", "xa", id_="xa1")
    r2, c2 = manifiesto(datos, "--prefijos", "XA", id_="xa2")
    assert r1.returncode == 0 and r2.returncode == 0
    lineas = [json.loads(l) for l in open(c1 / "entries.jsonl")]
    assert lineas and {l["prefijo"] for l in lineas} == {"XA"}
    assert json.load(open(c1 / "meta.json"))["entries_md5"] == json.load(open(c2 / "meta.json"))["entries_md5"]


def test_prefijo_fuera_de_catalogo_se_rechaza(datos):
    r, _ = manifiesto(datos, "--prefijos", "ZZ", id_="zz")
    assert r.returncode != 0 and "no están en el catálogo" in r.stderr


def test_md5_distinto_detiene_la_ejecucion(datos, tmp_path):
    copia = tmp_path / os.path.basename(datos["inventario"])
    shutil.copy(datos["inventario"], copia)
    with open(copia, "ab") as f:
        f.write(b"x")
    r = ejecutar("scripts/generar_manifiesto.py", "--inventario", str(copia), "--manifest-json", datos["manifest"],
                 "--catalogo", datos["catalogo"], "--id", "x", "--out", str(tmp_path), "--todo")
    assert r.returncode != 0 and "no coincide" in r.stderr


def test_resumen_no_contiene_sin(datos):
    r, carpeta = manifiesto(datos, "--todo", id_="resumen")
    sins = {l["key"].split("/")[1] for l in map(json.loads, open(carpeta / "entries.jsonl"))}
    assert not any(s in r.stdout for s in sins)

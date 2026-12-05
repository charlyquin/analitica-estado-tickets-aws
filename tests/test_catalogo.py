import pyarrow.parquet as pq

from conftest import ejecutar


def test_catalogo_tipado(datos):
    t = pq.read_table(datos["catalogo"])
    assert t.num_rows == 4
    assert t.schema.field("activa").type == "bool"
    assert t.column("prefix_record").to_pylist() == ["XA", "XB", "XC", "QZ"]


def test_catalogo_con_prefijo_duplicado_falla(tmp_path):
    csv = tmp_path / "c.csv"
    csv.write_text("id_practica,titulo_practica,prefix_record,activa,id_region,origen\n"
                   "1,A,XA,1,1,x\n2,B,XA,1,1,x\n", encoding="utf-8")
    r = ejecutar("scripts/catalogo_a_parquet.py", "--csv", str(csv), "--snapshot", "2026-01-15", "--out", str(tmp_path))
    assert r.returncode != 0 and "duplicado" in r.stdout

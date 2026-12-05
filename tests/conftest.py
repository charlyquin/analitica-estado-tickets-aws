import os, subprocess, sys

import pytest

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def ejecutar(*args, cwd=RAIZ):
    return subprocess.run([sys.executable, *args], cwd=cwd, capture_output=True, text=True)


@pytest.fixture(scope="session")
def datos(tmp_path_factory):
    """Inventario sintético, su manifest.json y el catálogo de ejemplo en Parquet."""
    d = tmp_path_factory.mktemp("datos")
    r = ejecutar("scripts/generar_datos_sinteticos.py", "--out", str(d / "sintetico"))
    assert r.returncode == 0, r.stderr
    r = ejecutar("scripts/catalogo_a_parquet.py", "--csv", "datos_ejemplo/catalogo_practicas.csv",
                 "--snapshot", "2026-01-15", "--out", str(d))
    assert r.returncode == 0, r.stdout + r.stderr
    return {
        "dir": d,
        "inventario": str(d / "sintetico" / "inventario-sintetico.parquet"),
        "manifest": str(d / "sintetico" / "manifest.json"),
        "catalogo": str(d / "reference" / "dim_practica" / "snapshot_date=2026-01-15" / "dim_practica.parquet"),
    }

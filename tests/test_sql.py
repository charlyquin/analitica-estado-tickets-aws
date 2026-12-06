import glob, os, re, sys

import pytest

from conftest import RAIZ

sys.path.insert(0, os.path.join(RAIZ, "scripts"))
from renderizar_sql import VARIABLE, renderizar  # noqa: E402

VALORES = {"ATHENA_DB": "analitica", "S3_BUCKET_ANALITICA": "bucket-analitica-ejemplo",
           "S3_RUTA_INVENTARIO": "s3://bucket-inventario-ejemplo/inventario/data/",
           "SNAPSHOT_DATE": "2026-01-15", "MANIFIESTO_ID": "hist_ejemplo",
           "VERSION": "v20260115_01", "ANIO_DOS": "2026"}
PLANTILLAS = sorted(glob.glob(os.path.join(RAIZ, "sql", "athena", "*.sql")))


@pytest.mark.parametrize("ruta", PLANTILLAS, ids=os.path.basename)
def test_plantillas_se_renderizan_sin_variables_pendientes(ruta):
    sql = renderizar(open(ruta, encoding="utf-8").read(), VALORES)
    assert not VARIABLE.search(sql)
    assert not re.search(r"s3://[^'$]*//", sql)


def test_variable_ausente_falla():
    with pytest.raises(KeyError):
        renderizar("LOCATION 's3://${S3_BUCKET_ANALITICA}/'", {})

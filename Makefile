# Acciones del proyecto. Uso: make <acción>
PY ?= python3

.PHONY: instalar demo pruebas athena limpiar

instalar:  ## Crea el entorno virtual e instala las dependencias
	$(PY) -m venv .venv
	.venv/bin/python -m pip install -r requirements.txt

demo:  ## Datos sintéticos, catálogo en Parquet y manifiesto completo, sin acceso a AWS
	$(PY) scripts/generar_datos_sinteticos.py --out datos/sintetico
	$(PY) scripts/catalogo_a_parquet.py --csv datos_ejemplo/catalogo_practicas.csv --snapshot 2026-01-15 --out datos
	$(PY) scripts/generar_manifiesto.py \
	    --inventario datos/sintetico/inventario-sintetico.parquet \
	    --manifest-json datos/sintetico/manifest.json \
	    --catalogo datos/reference/dim_practica/snapshot_date=2026-01-15/dim_practica.parquet \
	    --todo --id hist_ejemplo

pruebas:  ## Pruebas automáticas
	$(PY) -m pytest -q

athena:  ## Lanza en orden las 9 sentencias de sql/athena (requiere .env y credenciales de AWS)
	for f in sql/athena/0*.sql; do bash scripts/ejecutar_athena.sh "$$f" || exit 1; done

limpiar:  ## Borra los datos y salidas locales
	rm -rf datos salidas .pytest_cache

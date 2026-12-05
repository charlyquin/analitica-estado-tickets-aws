#!/usr/bin/env bash
# Lanza UNA plantilla .sql en Athena, espera a que termine e imprime el estado,
# los bytes escaneados (coste: 5 US$/TB, mínimo 10 MB por consulta) y el resultado.
# Las variables ${...} de la plantilla se toman de .env o del entorno (ver .env.example).
# No escribe nada local. Uso, desde la raíz del repositorio:
#   bash scripts/ejecutar_athena.sh sql/athena/01_crear_base.sql
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -f .env ]; then set -a; . ./.env; set +a; fi
PERFIL="${AWS_PROFILE:-default}"
REGION="${AWS_REGION:?Define AWS_REGION en .env}"
BASE="${ATHENA_DB:?Define ATHENA_DB en .env}"
SALIDA="s3://${S3_BUCKET_ANALITICA:?Define S3_BUCKET_ANALITICA en .env}/athena-results/"
PLANTILLA="${1:?Indica el archivo .sql}"
[ -f "$PLANTILLA" ] || { echo "No existe $PLANTILLA" >&2; exit 1; }

SQL="$(mktemp)"; trap 'rm -f "$SQL"' EXIT
python3 scripts/renderizar_sql.py "$PLANTILLA" > "$SQL"

CONTEXTO=()
[ "$(basename "$PLANTILLA")" = "01_crear_base.sql" ] || CONTEXTO=(--query-execution-context "Database=$BASE")

ID=$(aws athena start-query-execution --profile "$PERFIL" --region "$REGION" --work-group primary \
      --query-string "file://$SQL" ${CONTEXTO[@]+"${CONTEXTO[@]}"} \
      --result-configuration "OutputLocation=$SALIDA" \
      --query QueryExecutionId --output text)
echo "Consulta: $ID ($PLANTILLA)"

while :; do
  ESTADO=$(aws athena get-query-execution --profile "$PERFIL" --region "$REGION" --query-execution-id "$ID" \
            --query 'QueryExecution.Status.State' --output text)
  case "$ESTADO" in SUCCEEDED|FAILED|CANCELLED) break ;; esac
  sleep 2
done

aws athena get-query-execution --profile "$PERFIL" --region "$REGION" --query-execution-id "$ID" --output table \
  --query 'QueryExecution.{Estado:Status.State,Motivo:Status.StateChangeReason,BytesEscaneados:Statistics.DataScannedInBytes,MsMotor:Statistics.EngineExecutionTimeInMillis}'

[ "$ESTADO" = "SUCCEEDED" ] || exit 1

aws athena get-query-results --profile "$PERFIL" --region "$REGION" --query-execution-id "$ID" --output text \
  --query 'ResultSet.Rows[*].Data[*].VarCharValue' || true

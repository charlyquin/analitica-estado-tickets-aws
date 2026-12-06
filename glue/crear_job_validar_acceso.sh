#!/usr/bin/env bash
# Crea el rol de servicio de Glue, sube el script de validación y crea y lanza el job.
# Valores en .env: AWS_PROFILE, AWS_REGION, S3_BUCKET_EVENTOS, S3_BUCKET_ANALITICA, ATHENA_DB,
# MANIFIESTO_ID, PREFIJO_PILOTO y GLUE_ROLE. Ejecutar desde la raíz del repositorio.
set -euo pipefail
set -a; [ -f .env ] && . ./.env; set +a
export AWS_PAGER=""
A="--profile $AWS_PROFILE --region $AWS_REGION"
JOB=validar-acceso-glue
TMP="$(mktemp)"; trap 'rm -f "$TMP"' EXIT
python3 scripts/renderizar_sql.py glue/iam/politica-glue.json.tpl > "$TMP"

aws iam create-role --role-name "$GLUE_ROLE" --assume-role-policy-document file://glue/iam/trust-glue.json $A
aws iam put-role-policy --role-name "$GLUE_ROLE" --policy-name glue-acceso --policy-document "file://$TMP" $A
ROL_ARN=$(aws iam get-role --role-name "$GLUE_ROLE" --query Role.Arn --output text $A); sleep 10

aws s3 cp glue/validar_acceso_glue.py "s3://$S3_BUCKET_ANALITICA/scripts/glue/validar_acceso_glue.py" $A
aws glue create-job --name "$JOB" --role "$ROL_ARN" $A \
  --command "Name=glueetl,ScriptLocation=s3://$S3_BUCKET_ANALITICA/scripts/glue/validar_acceso_glue.py,PythonVersion=3" \
  --glue-version 5.0 --worker-type G.1X --number-of-workers 2 --timeout 15 --max-retries 0 \
  --default-arguments "{\"--MANIFIESTO\":\"s3://$S3_BUCKET_ANALITICA/manifests/historico/$MANIFIESTO_ID/prefijo=$PREFIJO_PILOTO/\",\"--SALIDA\":\"s3://$S3_BUCKET_ANALITICA/curated/validar_acceso_glue/\",\"--enable-metrics\":\"true\",\"--job-bookmark-option\":\"job-bookmark-disable\",\"--TempDir\":\"s3://$S3_BUCKET_ANALITICA/tmp/glue/\"}"
RUN=$(aws glue start-job-run --job-name "$JOB" --query JobRunId --output text $A)
echo "aws glue get-job-run --job-name $JOB --run-id $RUN $A --query 'JobRun.[JobRunState,ExecutionTime,NumberOfWorkers,WorkerType,ErrorMessage]'"

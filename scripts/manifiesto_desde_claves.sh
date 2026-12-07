#!/usr/bin/env bash
# P4.2/P4.3: escribe un manifiesto JSON Lines con el mismo formato que el consumidor de SQS (P3.1)
# a partir de una lista de claves de S3. Consulta cada objeto con head-object para tomar su fecha de escritura.
# Uso: scripts/manifiesto_desde_claves.sh BUCKET claves.txt > manifiesto.jsonl
set -euo pipefail
B="$1"; L="$2"; n=0
while IFS= read -r k; do
  [ -z "$k" ] && continue
  read -r lm size etag < <(aws s3api head-object --bucket "$B" --key "$k" \
      --query '[LastModified,ContentLength,ETag]' --output text)
  lm=$(python3 -c 'import sys,datetime as d; print(d.datetime.fromisoformat(sys.argv[1]).astimezone(d.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z"))' "$lm")
  printf '{"bucket":"%s","key":"%s","size":%s,"e_tag":"%s","last_modified":"%s"}\n' "$B" "$k" "$size" "${etag//\"/}" "$lm"
  n=$((n+1))
done < "$L"
echo "objetos: $n" >&2

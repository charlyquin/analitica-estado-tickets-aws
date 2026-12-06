{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "LeerPunteroYAgregados",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject"
      ],
      "Resource": [
        "arn:aws:s3:::${S3_BUCKET_ANALITICA}/curated/_publicacion/vigente.json",
        "arn:aws:s3:::${S3_BUCKET_ANALITICA}/curated/ticket_status_monthly/*"
      ]
    },
    {
      "Sid": "ListarBucket",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": "arn:aws:s3:::${S3_BUCKET_ANALITICA}"
    },
    {
      "Sid": "ResultadosAthena",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"
      ],
      "Resource": "arn:aws:s3:::${S3_BUCKET_ANALITICA}/athena-results/api/*"
    },
    {
      "Sid": "ConsultarAthena",
      "Effect": "Allow",
      "Action": [
        "athena:StartQueryExecution",
        "athena:GetQueryExecution",
        "athena:GetQueryResults",
        "athena:StopQueryExecution",
        "athena:GetWorkGroup"
      ],
      "Resource": "arn:aws:athena:${AWS_REGION}:${AWS_ACCOUNT_ID}:workgroup/primary"
    },
    {
      "Sid": "CatalogoGlue",
      "Effect": "Allow",
      "Action": [
        "glue:GetDatabase",
        "glue:GetTable",
        "glue:GetPartition",
        "glue:GetPartitions"
      ],
      "Resource": [
        "arn:aws:glue:${AWS_REGION}:${AWS_ACCOUNT_ID}:catalog",
        "arn:aws:glue:${AWS_REGION}:${AWS_ACCOUNT_ID}:database/${ATHENA_DB}",
        "arn:aws:glue:${AWS_REGION}:${AWS_ACCOUNT_ID}:table/${ATHENA_DB}/ticket_status_monthly"
      ]
    },
    {
      "Sid": "CacheDynamo",
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:PutItem"
      ],
      "Resource": "arn:aws:dynamodb:${AWS_REGION}:${AWS_ACCOUNT_ID}:table/${TABLA_CACHE}"
    },
    {
      "Sid": "Logs",
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents"
      ],
      "Resource": "arn:aws:logs:${AWS_REGION}:${AWS_ACCOUNT_ID}:log-group:/aws/lambda/${LAMBDA_API}:*"
    }
  ]
}
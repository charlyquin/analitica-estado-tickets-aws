{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "LeerEventosRaw",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject"
      ],
      "Resource": "arn:aws:s3:::${S3_BUCKET_EVENTOS}/raw/*"
    },
    {
      "Sid": "ListarEventosRaw",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket"
      ],
      "Resource": "arn:aws:s3:::${S3_BUCKET_EVENTOS}",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "raw/*"
          ]
        }
      }
    },
    {
      "Sid": "LeerEscribirAnalitica",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject"
      ],
      "Resource": [
        "arn:aws:s3:::${S3_BUCKET_ANALITICA}/scripts/*",
        "arn:aws:s3:::${S3_BUCKET_ANALITICA}/manifests/*",
        "arn:aws:s3:::${S3_BUCKET_ANALITICA}/curated/*",
        "arn:aws:s3:::${S3_BUCKET_ANALITICA}/tmp/*"
      ]
    },
    {
      "Sid": "LeerReferencia",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject"
      ],
      "Resource": "arn:aws:s3:::${S3_BUCKET_ANALITICA}/reference/*"
    },
    {
      "Sid": "ListarAnalitica",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket"
      ],
      "Resource": "arn:aws:s3:::${S3_BUCKET_ANALITICA}"
    },
    {
      "Sid": "CatalogoGlue",
      "Effect": "Allow",
      "Action": [
        "glue:GetDatabase",
        "glue:GetTable",
        "glue:GetTables",
        "glue:GetPartitions",
        "glue:CreateTable",
        "glue:UpdateTable",
        "glue:BatchCreatePartition",
        "glue:GetPartition",
        "glue:BatchGetPartition",
        "glue:CreatePartition"
      ],
      "Resource": [
        "arn:aws:glue:${AWS_REGION}:*:catalog",
        "arn:aws:glue:${AWS_REGION}:*:database/${ATHENA_DB}",
        "arn:aws:glue:${AWS_REGION}:*:table/${ATHENA_DB}/*"
      ]
    },
    {
      "Sid": "LogsGlue",
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents"
      ],
      "Resource": "arn:aws:logs:${AWS_REGION}:*:log-group:/aws-glue/*"
    },
    {
      "Sid": "MetricasGlue",
      "Effect": "Allow",
      "Action": [
        "cloudwatch:PutMetricData"
      ],
      "Resource": "*",
      "Condition": {
        "StringEquals": {
          "cloudwatch:namespace": "Glue"
        }
      }
    },
    {
      "Sid": "AthenaCoordinador",
      "Effect": "Allow",
      "Action": [
        "athena:StartQueryExecution",
        "athena:GetQueryExecution",
        "athena:GetWorkGroup"
      ],
      "Resource": "arn:aws:athena:${AWS_REGION}:*:workgroup/primary"
    },
    {
      "Sid": "ResultadosAthenaCoordinador",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:GetBucketLocation",
        "s3:AbortMultipartUpload"
      ],
      "Resource": [
        "arn:aws:s3:::${S3_BUCKET_ANALITICA}",
        "arn:aws:s3:::${S3_BUCKET_ANALITICA}/athena-results/coordinador/*"
      ]
    }
  ]
}
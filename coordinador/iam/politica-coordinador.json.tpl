{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListarPendientes",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket"
      ],
      "Resource": "arn:aws:s3:::${S3_BUCKET_ANALITICA}",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "manifests/incremental/pendiente/*"
          ]
        }
      }
    },
    {
      "Sid": "ArrancarJob",
      "Effect": "Allow",
      "Action": [
        "glue:StartJobRun"
      ],
      "Resource": "arn:aws:glue:${AWS_REGION}:${AWS_ACCOUNT_ID}:job/${JOB_INCREMENTAL}"
    },
    {
      "Sid": "Logs",
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents"
      ],
      "Resource": "arn:aws:logs:${AWS_REGION}:${AWS_ACCOUNT_ID}:log-group:/aws/lambda/${LAMBDA_COORDINADOR}:*"
    }
  ]
}
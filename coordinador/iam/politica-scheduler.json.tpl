{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "InvocarCoordinador",
      "Effect": "Allow",
      "Action": "lambda:InvokeFunction",
      "Resource": "arn:aws:lambda:${AWS_REGION}:${AWS_ACCOUNT_ID}:function:${LAMBDA_COORDINADOR}"
    }
  ]
}
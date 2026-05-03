#!/bin/bash
# Initialize LocalStack with required SQS queues and S3 bucket
set -e

echo "Initializing LocalStack resources..."

AWS_CMD="aws --endpoint-url=http://localhost:4566 --region us-east-1"

# Create SQS queues
$AWS_CMD sqs create-queue --queue-name codesandbox-jobs-high \
  --attributes VisibilityTimeout=660,MessageRetentionPeriod=86400
echo "Created SQS queue: codesandbox-jobs-high"

$AWS_CMD sqs create-queue --queue-name codesandbox-jobs-standard \
  --attributes VisibilityTimeout=660,MessageRetentionPeriod=86400
echo "Created SQS queue: codesandbox-jobs-standard"

$AWS_CMD sqs create-queue --queue-name codesandbox-jobs-high-dlq
$AWS_CMD sqs create-queue --queue-name codesandbox-jobs-standard-dlq
echo "Created DLQ queues"

# Create S3 bucket
$AWS_CMD s3 mb s3://codesandbox-artifacts
echo "Created S3 bucket: codesandbox-artifacts"

echo "LocalStack initialization complete."

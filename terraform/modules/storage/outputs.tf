output "bucket_name" { value = aws_s3_bucket.artifacts.bucket }
output "bucket_arn" { value = aws_s3_bucket.artifacts.arn }
output "service_log_group" { value = aws_cloudwatch_log_group.service.name }
output "sandbox_log_group" { value = aws_cloudwatch_log_group.sandbox.name }

output "high_queue_url" { value = aws_sqs_queue.jobs["high"].url }
output "standard_queue_url" { value = aws_sqs_queue.jobs["standard"].url }
output "high_queue_arn" { value = aws_sqs_queue.jobs["high"].arn }
output "standard_queue_arn" { value = aws_sqs_queue.jobs["standard"].arn }

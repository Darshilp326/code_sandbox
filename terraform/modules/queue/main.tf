locals {
  queues = ["high", "standard"]
}

resource "aws_sqs_queue" "jobs" {
  for_each                   = toset(local.queues)
  name                       = "${var.name_prefix}-jobs-${each.key}"
  visibility_timeout_seconds = 660
  message_retention_seconds  = 86400
  receive_wait_time_seconds  = 20
  tags                       = var.tags
}

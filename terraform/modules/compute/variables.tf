variable "name_prefix" {
  type = string
}

variable "aws_region" {
  type = string
}

variable "aws_account_id" {
  type = string
}

variable "subnet_ids" {
  type = list(string)
}

variable "service_sg_id" {
  type = string
}

variable "sandbox_sg_id" {
  type = string
}

variable "sqs_queue_arns" {
  type = list(string)
}

variable "high_queue_url" {
  type = string
}

variable "standard_queue_url" {
  type = string
}

variable "artifacts_bucket" {
  type = string
}

variable "artifacts_bucket_arn" {
  type = string
}

variable "service_log_group" {
  type = string
}

variable "sandbox_log_group" {
  type = string
}

variable "tags" {
  type    = map(string)
  default = {}
}

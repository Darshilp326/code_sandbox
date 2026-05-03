variable "name_prefix" {
  type = string
}

variable "aws_account_id" {
  type = string
}

variable "artifact_retention_days" {
  type    = number
  default = 7
}

variable "tags" {
  type    = map(string)
  default = {}
}

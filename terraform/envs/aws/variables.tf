variable "project_name" {
  type    = string
  default = "codesandbox"
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "artifact_retention_days" {
  type    = number
  default = 7
}

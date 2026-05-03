terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
  }
}

provider "aws" {
  region = var.aws_region
}

data "aws_caller_identity" "current" {}

locals {
  name_prefix = var.project_name
  tags = {
    Project   = var.project_name
    ManagedBy = "terraform"
  }
}

module "networking" {
  source      = "../../modules/networking"
  name_prefix = local.name_prefix
  tags        = local.tags
}

module "storage" {
  source                  = "../../modules/storage"
  name_prefix             = local.name_prefix
  aws_account_id          = data.aws_caller_identity.current.account_id
  artifact_retention_days = var.artifact_retention_days
  tags                    = local.tags
}

module "queue" {
  source      = "../../modules/queue"
  name_prefix = local.name_prefix
  tags        = local.tags
}

module "compute" {
  source               = "../../modules/compute"
  name_prefix          = local.name_prefix
  aws_region           = var.aws_region
  aws_account_id       = data.aws_caller_identity.current.account_id
  subnet_ids           = module.networking.subnet_ids
  service_sg_id        = module.networking.service_sg_id
  sandbox_sg_id        = module.networking.sandbox_sg_id
  sqs_queue_arns       = [module.queue.high_queue_arn, module.queue.standard_queue_arn]
  high_queue_url       = module.queue.high_queue_url
  standard_queue_url   = module.queue.standard_queue_url
  artifacts_bucket     = module.storage.bucket_name
  artifacts_bucket_arn = module.storage.bucket_arn
  service_log_group    = module.storage.service_log_group
  sandbox_log_group    = module.storage.sandbox_log_group
  tags                 = local.tags
}

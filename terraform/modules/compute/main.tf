resource "aws_ecr_repository" "api" {
  name                 = "${var.name_prefix}-api"
  image_tag_mutability = "MUTABLE"
  force_delete         = true
  tags                 = var.tags
}

resource "aws_ecr_repository" "worker" {
  name                 = "${var.name_prefix}-worker"
  image_tag_mutability = "MUTABLE"
  force_delete         = true
  tags                 = var.tags
}

resource "aws_ecr_repository" "sandbox" {
  name                 = "${var.name_prefix}-sandbox"
  image_tag_mutability = "MUTABLE"
  force_delete         = true
  tags                 = var.tags
}

resource "aws_iam_role" "task_execution" {
  name = "${var.name_prefix}-task-execution-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy_attachment" "task_execution_managed" {
  role       = aws_iam_role.task_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role" "service" {
  name = "${var.name_prefix}-service-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy" "service" {
  role = aws_iam_role.service.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["sqs:SendMessage", "sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility", "sqs:GetQueueAttributes"]
        Resource = var.sqs_queue_arns
      },
      {
        Effect   = "Allow"
        Action   = ["ecs:RunTask", "ecs:StopTask", "ecs:DescribeTasks", "ecs:ListTasks", "ecs:TagResource"]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["iam:PassRole"]
        Resource = [aws_iam_role.task_execution.arn, aws_iam_role.sandbox_task.arn]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:GetObject"]
        Resource = "${var.artifacts_bucket_arn}/*"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = var.artifacts_bucket_arn
      },
      {
        Effect   = "Allow"
        Action   = ["logs:FilterLogEvents", "logs:GetLogEvents"]
        Resource = "*"
      }
    ]
  })
}

resource "aws_iam_role" "sandbox_task" {
  name = "${var.name_prefix}-sandbox-task-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_ecs_cluster" "main" {
  name = "${var.name_prefix}-cluster"
  tags = var.tags
}

resource "aws_ecs_cluster_capacity_providers" "main" {
  cluster_name       = aws_ecs_cluster.main.name
  capacity_providers = ["FARGATE", "FARGATE_SPOT"]
  default_capacity_provider_strategy {
    capacity_provider = "FARGATE_SPOT"
    weight            = 1
    base              = 0
  }
}

# Sandbox task definition (worker spawns one of these per job)
resource "aws_ecs_task_definition" "sandbox" {
  family                   = "${var.name_prefix}-sandbox"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.sandbox_task.arn

  container_definitions = jsonencode([{
    name      = "sandbox"
    image     = "${aws_ecr_repository.sandbox.repository_url}:latest"
    essential = true
    # asciinema only mirrors its child's PTY output to its own stdout when
    # stdout is a TTY. Without this, CloudWatch Logs (and therefore stdout.log
    # in the flight recorder) would be empty even though session.cast captures
    # the recording. TTY mode merges stdout/stderr — acceptable trade-off.
    pseudoTerminal = true
    environment = [
      { name = "JOB_ID", value = "OVERRIDE_AT_RUNTIME" }
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = var.sandbox_log_group
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "sandbox"
      }
    }
    linuxParameters = {
      initProcessEnabled = true
    }
  }])

  tags = var.tags
}

# Combined api + worker + redis task (always-on)
resource "aws_ecs_task_definition" "service" {
  family                   = "${var.name_prefix}-service"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.service.arn

  container_definitions = jsonencode([
    {
      name      = "redis"
      image     = "redis:7-alpine"
      essential = true
      command   = ["redis-server", "--maxmemory", "128mb", "--maxmemory-policy", "allkeys-lru"]
      portMappings = [{ containerPort = 6379, protocol = "tcp" }]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = var.service_log_group
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "redis"
        }
      }
    },
    {
      name      = "api"
      image     = "${aws_ecr_repository.api.repository_url}:latest"
      essential = true
      portMappings = [{ containerPort = 8000, protocol = "tcp" }]
      environment = [
        { name = "REDIS_URL", value = "redis://localhost:6379" },
        { name = "AWS_REGION", value = var.aws_region },
        { name = "SQS_HIGH_QUEUE_URL", value = var.high_queue_url },
        { name = "SQS_STANDARD_QUEUE_URL", value = var.standard_queue_url },
        { name = "S3_BUCKET", value = var.artifacts_bucket },
        { name = "ENVIRONMENT", value = "aws" }
      ]
      dependsOn = [{ containerName = "redis", condition = "START" }]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = var.service_log_group
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "api"
        }
      }
    },
    {
      name      = "worker"
      image     = "${aws_ecr_repository.worker.repository_url}:latest"
      essential = true
      environment = [
        { name = "REDIS_URL", value = "redis://localhost:6379" },
        { name = "AWS_REGION", value = var.aws_region },
        { name = "HIGH_PRIORITY_QUEUE_URL", value = var.high_queue_url },
        { name = "STANDARD_QUEUE_URL", value = var.standard_queue_url },
        { name = "S3_BUCKET", value = var.artifacts_bucket },
        { name = "ENVIRONMENT", value = "aws" },
        { name = "ECS_CLUSTER_ARN", value = aws_ecs_cluster.main.arn },
        { name = "TASK_DEFINITION_ARN", value = aws_ecs_task_definition.sandbox.arn },
        { name = "SUBNET_IDS", value = join(",", var.subnet_ids) },
        { name = "SECURITY_GROUP_IDS", value = var.sandbox_sg_id },
        { name = "CLOUDWATCH_LOG_GROUP", value = var.sandbox_log_group },
        { name = "SANDBOX_IMAGE", value = "${aws_ecr_repository.sandbox.repository_url}:latest" },
        { name = "MAX_CONCURRENT_JOBS", value = "5" }
      ]
      dependsOn = [{ containerName = "redis", condition = "START" }]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = var.service_log_group
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "worker"
        }
      }
    }
  ])

  tags = var.tags
}

resource "aws_ecs_service" "main" {
  name            = "${var.name_prefix}-service"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.service.arn
  desired_count   = 0
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.subnet_ids
    security_groups  = [var.service_sg_id]
    assign_public_ip = true
  }

  lifecycle {
    ignore_changes = [desired_count]
  }

  tags = var.tags
}

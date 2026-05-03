# CodeSandbox — Architecture

## Table of Contents

1. [System Overview](#1-system-overview)
2. [AWS Network Layout](#2-aws-network-layout)
3. [Component Deep-Dive](#3-component-deep-dive)
   - [VPC](#31-vpc)
   - [Subnets](#32-subnets)
   - [Internet Gateway & NAT Gateway](#33-internet-gateway--nat-gateway)
   - [Route Tables](#34-route-tables)
   - [Security Groups](#35-security-groups)
   - [ECS Cluster & Task Definition](#36-ecs-cluster--task-definition)
   - [IAM Roles](#37-iam-roles)
   - [SQS Queues](#38-sqs-queues)
   - [ElastiCache Redis](#39-elasticache-redis)
   - [S3 Bucket](#310-s3-bucket)
   - [Lambda Reaper + EventBridge](#311-lambda-reaper--eventbridge)
4. [Request Lifecycle (end-to-end)](#4-request-lifecycle-end-to-end)
5. [Terraform Module Structure](#5-terraform-module-structure)
6. [Terraform Dependency Order](#6-terraform-dependency-order)
7. [Network Isolation — How It Works](#7-network-isolation--how-it-works)
8. [Local vs AWS — Side-by-Side](#8-local-vs-aws--side-by-side)

---

## 1. System Overview

```
                          ┌──────────────────────────────────────────────────────┐
                          │                      AWS                             │
  Client (curl / app)     │                                                      │
         │                │   ┌─────────┐    ┌──────────────────────────────┐   │
         │ POST /jobs      │   │   API   │    │            SQS               │   │
         └───────────────►│──►│FastAPI  │───►│  jobs-high  │  jobs-standard │   │
                          │   │         │    └──────┬───────────────┬────────┘   │
         ◄────────────────│◄──│job_id   │           │               │            │
         {job_id, queued} │   └────┬────┘           │ poll          │ poll       │
                          │        │ WebSocket       │               │            │
                          │        │ log stream      ▼               ▼            │
                          │        │          ┌─────────────────────────────┐    │
                          │        │          │         Worker              │    │
                          │   ┌────▼────┐     │  JobConsumer (asyncio)      │    │
                          │   │  Redis  │◄────│  Semaphore(5 concurrent)    │    │
                          │   │pub/sub  │     │  RateLimiter (token bucket) │    │
                          │   │ state   │     └──────────────┬──────────────┘    │
                          │   └─────────┘                    │ ecs.run_task()    │
                          │                                   ▼                   │
                          │                    ┌─────────────────────────────┐   │
                          │                    │   Fargate Task (per job)    │   │
                          │                    │   sandbox container          │   │
                          │                    │   - isolated network         │   │
                          │                    │   - no AWS credentials       │   │
                          │                    │   - internet egress only     │   │
                          │                    └──────────────┬───────────────┘  │
                          │                                    │ on completion     │
                          │                    ┌──────────────▼───────────────┐  │
                          │                    │   S3: flights/{job_id}/      │  │
                          │                    │   stdout.log  stderr.log     │  │
                          │                    │   metadata.json              │  │
                          │                    └──────────────────────────────┘  │
                          │                                                       │
                          │   ┌──────────────────────────────────────────────┐   │
                          │   │  Lambda Reaper (every 60s via EventBridge)   │   │
                          │   │  Kills any Fargate task older than 630s      │   │
                          │   └──────────────────────────────────────────────┘   │
                          └──────────────────────────────────────────────────────┘
```

---

## 2. AWS Network Layout

```
AWS Region: us-east-1
│
└── VPC: 10.0.0.0/16  (65,536 IPs)
    │
    ├── PUBLIC SUBNET — 10.0.0.0/24  (AZ: us-east-1a)
    │       └── NAT Gateway  (Elastic IP: <static public IP>)
    │
    ├── PUBLIC SUBNET — 10.0.1.0/24  (AZ: us-east-1b)
    │
    │   ↑ Internet Gateway attached to VPC (bidirectional for public subnets)
    │
    ├── PRIVATE SUBNET — 10.0.10.0/24  (AZ: us-east-1a)
    │       ├── Fargate Tasks (sandbox containers)
    │       ├── Worker (ECS Service)
    │       └── ElastiCache Redis node
    │
    └── PRIVATE SUBNET — 10.0.11.0/24  (AZ: us-east-1b)
            ├── Fargate Tasks (sandbox containers)
            └── ElastiCache Redis standby (if Multi-AZ enabled)

    Route table (public):   0.0.0.0/0 → Internet Gateway
    Route table (private):  0.0.0.0/0 → NAT Gateway
```

Private subnets can **initiate** outbound connections to the internet (via NAT) but **cannot receive** any inbound connections from the internet. There is no path in.

---

## 3. Component Deep-Dive

### 3.1 VPC

**What it is:** A logically isolated section of AWS where all your resources live. Think of it as your own private data center network inside AWS.

**Terraform resource:** `aws_vpc` in `modules/networking/main.tf`

```hcl
resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr        # "10.0.0.0/16"
  enable_dns_hostnames = true                # containers can resolve internal names
  enable_dns_support   = true
}
```

`enable_dns_hostnames = true` is required for ECS tasks to resolve things like `redis.internal` or ECR endpoint hostnames. Without it, containers can't reach AWS services by name.

---

### 3.2 Subnets

**What they are:** Subdivisions of the VPC CIDR, each locked to one Availability Zone.

**Terraform resource:** `aws_subnet` (created with `count` for multiple AZs)

```hcl
# Public subnets — one per AZ
resource "aws_subnet" "public" {
  count             = length(var.availability_zones)   # 2 subnets
  vpc_id            = aws_vpc.main.id
  cidr_block        = cidrsubnet(var.vpc_cidr, 8, count.index)
  # count=0 → cidrsubnet("10.0.0.0/16", 8, 0) = "10.0.0.0/24"
  # count=1 → cidrsubnet("10.0.0.0/16", 8, 1) = "10.0.1.0/24"
  availability_zone       = var.availability_zones[count.index]
  map_public_ip_on_launch = true   # instances here get a public IP automatically
}

# Private subnets — offset by 10 to avoid overlap with public
resource "aws_subnet" "private" {
  count      = length(var.availability_zones)
  cidr_block = cidrsubnet(var.vpc_cidr, 8, count.index + 10)
  # count=0 → "10.0.10.0/24"
  # count=1 → "10.0.11.0/24"
  map_public_ip_on_launch = false   # no public IPs — private only
}
```

`cidrsubnet(base, newbits, netnum)` carves the VPC CIDR into smaller `/24` blocks. The `+10` offset for private subnets just ensures they don't overlap with public ones.

**Why two AZs?** High availability. If `us-east-1a` goes down, Fargate can still place tasks in `us-east-1b`. AWS spreads tasks across AZs automatically.

---

### 3.3 Internet Gateway & NAT Gateway

**What they are:** The two exit doors from the VPC.

| | Internet Gateway (IGW) | NAT Gateway |
|---|---|---|
| **Direction** | Bidirectional | Outbound only |
| **Used by** | Public subnets | Private subnets |
| **Inbound possible?** | Yes | No |
| **Cost** | Free | ~$0.045/hr + data |

**Terraform resources:**

```hcl
# IGW — attached to VPC, allows public subnets to reach internet bidirectionally
resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
}

# Elastic IP — static public IP assigned to the NAT Gateway
resource "aws_eip" "nat" {
  domain = "vpc"
}

# NAT Gateway — sits in a public subnet, forwards private subnet traffic outbound
resource "aws_nat_gateway" "main" {
  allocation_id = aws_eip.nat.id
  subnet_id     = aws_subnet.public[0].id    # must be in a PUBLIC subnet
  depends_on    = [aws_internet_gateway.main] # IGW must exist first
}
```

The NAT Gateway gets the Elastic IP as its public-facing address. When a Fargate task in a private subnet makes an outbound request (e.g. `pip install requests`), the packet goes:

```
Fargate task (10.0.10.x)
    → Private subnet route table: 0.0.0.0/0 → NAT Gateway
    → NAT Gateway translates source IP to its Elastic IP
    → Internet Gateway forwards to internet
    → Response returns to Elastic IP
    → NAT Gateway translates back to 10.0.10.x
    → Task receives response
```

The internet only ever sees the NAT Gateway's Elastic IP — not the task's private IP.

---

### 3.4 Route Tables

**What they are:** Rules that tell subnets where to send traffic based on destination IP.

**Terraform resources:**

```hcl
# Public route table: local traffic stays local, everything else → IGW
resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }
}

# Private route table: local traffic stays local, everything else → NAT
resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.main.id
  }
}

# Associations: wire each subnet to its route table
resource "aws_route_table_association" "public" {
  count          = length(aws_subnet.public)
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

resource "aws_route_table_association" "private" {
  count          = length(aws_subnet.private)
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}
```

Without the associations, subnets use the VPC's **default route table** which has no `0.0.0.0/0` route — meaning no internet access at all.

Every route table also has an implicit **local route** (`10.0.0.0/16 → local`) that allows all resources within the VPC to reach each other. Security groups are the second layer that restricts this.

---

### 3.5 Security Groups

**What they are:** Stateful firewalls attached to individual resources (tasks, clusters, cache nodes). They operate at the Elastic Network Interface level.

**Stateful** means: if an outbound connection is allowed, the inbound response is automatically allowed without needing an explicit inbound rule. This is different from NACLs (Network ACLs) which are stateless.

Three security groups are created in `modules/networking/main.tf`:

---

**`sandbox_task` SG** — attached to every Fargate sandbox container

```hcl
resource "aws_security_group" "sandbox_task" {
  # NO inbound rules — nothing can initiate a connection to the sandbox
  egress {
    from_port   = 443; to_port = 443; protocol = "tcp"
    cidr_blocks = ["0.0.0.0/0"]   # HTTPS to internet ✓
  }
  egress {
    from_port   = 80; to_port = 80; protocol = "tcp"
    cidr_blocks = ["0.0.0.0/0"]   # HTTP to internet ✓
  }
  egress {
    from_port   = 53; to_port = 53; protocol = "udp"
    cidr_blocks = ["0.0.0.0/0"]   # DNS ✓
  }
  # NO rule for VPC CIDR (10.0.0.0/16)
  # → sandbox CANNOT reach Redis, worker, or any internal service
}
```

This is the primary network isolation mechanism. Even though Redis and the worker are in the same VPC (same `/16`), the sandbox has no egress rule covering `10.0.0.0/16`, so those packets are dropped.

---

**`worker` SG** — attached to the worker process

```hcl
resource "aws_security_group" "worker" {
  # NO inbound rules
  egress {
    from_port   = 0; to_port = 0; protocol = "-1"
    cidr_blocks = ["0.0.0.0/0"]   # all outbound — worker reaches SQS, ECS, S3, Redis
  }
}
```

The worker needs to reach: SQS (HTTPS), ECS control plane (HTTPS), S3 (HTTPS), SSM (HTTPS), Redis (TCP 6379), CloudWatch Logs (HTTPS). Rather than enumerate all AWS service endpoints, we allow all outbound and rely on IAM to restrict what actions are permitted.

---

**`redis` SG** — attached to ElastiCache

```hcl
resource "aws_security_group" "redis" {
  ingress {
    from_port       = 6379; to_port = 6379; protocol = "tcp"
    security_groups = [aws_security_group.worker.id]
    # Only traffic FROM resources in the worker SG is allowed
    # Sandbox tasks use a different SG → cannot connect to Redis
  }
}
```

The ingress rule references `worker.id` (a security group ID), not an IP range. This means "allow any resource that has this security group attached" — which is exactly the worker. Even if a sandbox task knew the Redis IP, its packets would be dropped at the Redis ENI because it's not presenting the worker's SG.

---

### 3.6 ECS Cluster & Task Definition

**ECS Cluster** — a logical namespace. It doesn't provision any servers; it just groups tasks and services.

```hcl
resource "aws_ecs_cluster" "main" {
  name = "codesandbox-dev-cluster"
  setting {
    name  = "containerInsights"
    value = "enabled"   # auto-publish CPU/memory/network metrics to CloudWatch
  }
}

resource "aws_ecs_cluster_capacity_providers" "main" {
  capacity_providers = ["FARGATE", "FARGATE_SPOT"]
  default_capacity_provider_strategy {
    capacity_provider = "FARGATE_SPOT"   # default to Spot (70% cheaper)
    weight            = 1
  }
}
```

`FARGATE_SPOT` uses spare AWS capacity at a steep discount. Tasks can be interrupted with 2 minutes notice — acceptable for code sandboxes where jobs are short (< 10 min) and the queue absorbs retries.

---

**Task Definition** — the blueprint for sandbox containers. Created once, used for every job.

```hcl
resource "aws_ecs_task_definition" "sandbox" {
  family                   = "codesandbox-dev-sandbox"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"   # each task gets its own ENI + private IP
  cpu                      = "512"      # 0.5 vCPU (overridden per job at runtime)
  memory                   = "1024"     # 1 GB   (overridden per job at runtime)
  execution_role_arn       = aws_iam_role.task_execution.arn
  task_role_arn            = aws_iam_role.sandbox_task.arn

  container_definitions = jsonencode([{
    name  = "sandbox"
    image = var.sandbox_image     # ECR URI — set at terraform apply time
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = "/codesandbox/sandbox"
        "awslogs-region"        = "us-east-1"
        "awslogs-stream-prefix" = "sandbox"   # stream name = sandbox/{container_name}/{task_id}
      }
    }
    linuxParameters = {
      capabilities = { drop = ["ALL"]; add = ["NET_RAW"] }
      initProcessEnabled = true   # PID 1 is tini — proper signal forwarding + zombie reaping
    }
  }])
}
```

`network_mode = "awsvpc"` is required for Fargate. It means each task gets a dedicated ENI with its own private IP — enabling per-task security group enforcement. With `bridge` mode (used by EC2), all containers on a host share the host's ENI.

When the worker calls `ecs.run_task()`, it passes `containerOverrides` to set `JOB_PAYLOAD`, `JOB_ID`, and any per-job environment variables. The task definition is the base; overrides are applied at launch time.

---

### 3.7 IAM Roles

Three separate roles — least-privilege throughout.

```
┌─────────────────────────────────────────────────────────────────────┐
│                                                                     │
│  task_execution_role          Used by: ECS AGENT (not your code)   │
│  ─────────────────────        ───────────────────────────────────── │
│  AmazonECSTaskExecutionRolePolicy (AWS managed):                    │
│    - ecr:GetAuthorizationToken                                      │
│    - ecr:BatchGetImage         → pull sandbox image from ECR        │
│    - logs:CreateLogStream      → create CloudWatch stream per task  │
│    - logs:PutLogEvents         → write container logs               │
│  Custom inline policy:                                              │
│    - ssm:GetParameters         → inject secrets from SSM into task  │
│                                                                     │
│  sandbox_task_role            Used by: SANDBOX CONTAINER code      │
│  ─────────────────────        ───────────────────────────────────── │
│  No policies attached.                                              │
│  Any AWS SDK call from user code → AccessDenied                     │
│                                                                     │
│  worker_role                  Used by: WORKER PROCESS              │
│  ─────────────────────        ───────────────────────────────────── │
│    - sqs:*             on queue ARNs only                           │
│    - ecs:RunTask       on *  (must launch tasks)                    │
│    - ecs:StopTask      on *  (must kill tasks)                      │
│    - ecs:DescribeTasks on *  (must poll task status)                │
│    - iam:PassRole      on task_execution + sandbox_task roles only  │
│    - s3:PutObject      on artifacts-bucket/flights/* only           │
│    - s3:GetObject      on artifacts-bucket/flights/* only           │
│    - ssm:PutParameter  on /sandbox/* path only                      │
│    - ssm:DeleteParameter on /sandbox/* path only                    │
│    - logs:FilterLogEvents  on *  (to stream logs back via polling)  │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

`iam:PassRole` deserves special mention. When the worker calls `ecs.run_task()` and specifies `executionRoleArn` and `taskRoleArn`, AWS checks whether the caller (the worker) is allowed to "pass" those roles to ECS. Without this permission, `run_task()` returns an `AccessDenied` error even if all other permissions are correct.

---

### 3.8 SQS Queues

Four queues created via `for_each = toset(["high", "standard"])`:

```
codesandbox-dev-jobs-high          ← high priority jobs
codesandbox-dev-jobs-standard      ← standard priority jobs
codesandbox-dev-jobs-high-dlq      ← failed high priority jobs (after 3 attempts)
codesandbox-dev-jobs-standard-dlq  ← failed standard jobs
```

```hcl
resource "aws_sqs_queue" "jobs" {
  for_each = toset(["high", "standard"])

  visibility_timeout_seconds = 660    # 11 min — message hidden from other workers while processing
  message_retention_seconds  = 86400  # 24 hours — unprocessed messages expire
  receive_wait_time_seconds  = 20     # long polling — waits 20s before returning empty

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq[each.key].arn
    maxReceiveCount     = 3    # move to DLQ after 3 failed delivery attempts
  })
}
```

**Visibility timeout (660s)** is the reaper mechanism for the worker layer. When a worker picks up a message, it becomes invisible to all other workers for 660 seconds. If the worker processes the job and calls `delete_message()`, the message is gone. If the worker crashes before calling `delete_message()`, the message reappears after 660 seconds and another worker picks it up.

**Long polling (20s)** means the worker's `sqs.receive_message()` call blocks for up to 20 seconds waiting for a message instead of returning immediately if the queue is empty. This reduces SQS API calls by ~95% and cuts costs on quiet queues.

**DLQ redrive** — after 3 failed attempts, the message moves to the DLQ where it sits for 14 days. You can inspect failed messages in the AWS console, fix the bug, then redrive them back to the main queue.

---

### 3.9 ElastiCache Redis

Used for three things: job state (Redis hashes), live log streaming (pub/sub), and rate limiting (token bucket).

```hcl
resource "aws_elasticache_subnet_group" "main" {
  name       = "codesandbox-dev-redis-subnet-group"
  subnet_ids = var.private_subnet_ids   # Redis lives in private subnets only
}

resource "aws_elasticache_cluster" "redis" {
  cluster_id           = "codesandbox-dev-redis"
  engine               = "redis"
  node_type            = "cache.t3.micro"   # 0.5 vCPU, 0.5 GB RAM — fine for dev
  num_cache_nodes      = 1
  parameter_group_name = "default.redis7"
  engine_version       = "7.1"
  port                 = 6379
  subnet_group_name    = aws_elasticache_subnet_group.main.name
  security_group_ids   = [var.redis_sg_id]   # only worker SG can reach port 6379
}
```

The subnet group tells ElastiCache which subnets it can place the node in. AWS picks one of the provided private subnets. The `redis_sg_id` ensures only resources with the `worker` security group can open connections to port 6379 — sandbox tasks cannot reach Redis even though they're in the same VPC.

**Redis key schema used by the application:**

```
job:{job_id}              Hash   → job state fields (status, started_at, exit_code, ...)
logs:{job_id}             Channel → pub/sub for live log streaming to WebSocket clients
logs:{job_id}:history     List   → append-only log history for late subscribers (1h TTL)
rate_limit:{user_id}      Hash   → token bucket fields (tokens, last_refill)
```

---

### 3.10 S3 Bucket

Stores flight recorder artifacts after each job completes.

```hcl
resource "aws_s3_bucket" "artifacts" {
  bucket        = "codesandbox-dev-artifacts-{account_id}"  # globally unique
  force_destroy = true   # terraform destroy can empty + delete this bucket in dev
}
```

Additional configuration resources:

| Resource | Purpose |
|---|---|
| `aws_s3_bucket_public_access_block` | All four public-access flags set to `true` — bucket and objects can never be made public |
| `aws_s3_bucket_server_side_encryption_configuration` | AES-256 encryption at rest for all objects |
| `aws_s3_bucket_lifecycle_configuration` | Auto-delete `flights/` objects after 30 days |
| `aws_s3_bucket_versioning` | Disabled — artifacts are write-once, versioning adds cost for no benefit |

**Object layout per job:**

```
flights/{job_id}/
    stdout.log          full stdout from the sandbox
    stderr.log          full stderr from the sandbox
    metadata.json       timing, exit_code, resource limits, line counts
    workspace.tar.gz    snapshot of /workspace (optional)
```

The worker generates a **pre-signed URL** for `metadata.json` valid for 24 hours and returns it in the job response. The client can download it without any AWS credentials.

---

### 3.11 Lambda Reaper + EventBridge

A defense-in-depth mechanism that kills runaway Fargate tasks.

```hcl
# Package reaper/ Python code into a zip at terraform plan time
data "archive_file" "reaper" {
  type        = "zip"
  source_dir  = "../../../reaper"
  output_path = "./reaper.zip"
}

resource "aws_lambda_function" "reaper" {
  filename         = data.archive_file.reaper.output_path
  function_name    = "codesandbox-dev-reaper"
  runtime          = "python3.11"
  handler          = "lambda_function.handler"
  timeout          = 60
  source_code_hash = data.archive_file.reaper.output_base64sha256  # redeploy on code change

  environment {
    variables = {
      ECS_CLUSTER_ARN     = aws_ecs_cluster.main.arn
      REDIS_URL           = var.redis_url
      MAX_RUNTIME_SECONDS = "630"
    }
  }
}

# EventBridge rule: fires every 60 seconds
resource "aws_cloudwatch_event_rule" "reaper" {
  schedule_expression = "rate(1 minute)"
}

# Wire rule → Lambda
resource "aws_cloudwatch_event_target" "reaper" {
  rule = aws_cloudwatch_event_rule.reaper.name
  arn  = aws_lambda_function.reaper.arn
}

# Allow EventBridge to invoke the Lambda (explicit permission required)
resource "aws_lambda_permission" "reaper_eventbridge" {
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.reaper.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.reaper.arn
}
```

Every 60 seconds, the Lambda:
1. Lists all ECS tasks in the cluster with `sandbox=true` tag
2. For each task: checks `startedAt` timestamp
3. If age > 630 seconds: calls `ecs.stop_task()`, writes `status=timeout` to Redis, publishes a terminal log event so WebSocket clients close cleanly

The reaper is the backup. The primary timeout mechanism is `asyncio.wait_for()` in the worker. If the worker crashes entirely, the SQS visibility timeout (660s) handles retry. The reaper handles the case where a Fargate task is somehow still running after all other mechanisms have failed.

---

## 4. Request Lifecycle (end-to-end)

```
Step 1 — Client submits job
  POST /jobs  →  API validates request
               →  redis HSET job:{id} status=queued
               →  sqs.send_message(jobs-high or jobs-standard)
               ←  returns {job_id, status:"queued"}   immediately

Step 2 — Worker picks up job
  Worker polls SQS (high queue first, then standard)
  Checks Redis token bucket → allowed?
    No  → extend SQS visibility 30s, skip (retry later)
    Yes → acquire asyncio Semaphore (blocks if 5 jobs already running)
        → redis HSET status=running, started_at=now

Step 3 — Fargate task launches
  worker calls ecs.run_task(
    cluster=..., taskDefinition=...,
    launchType=FARGATE,
    overrides={JOB_PAYLOAD="...", JOB_ID="..."},
    networkConfiguration={subnets=[private], securityGroups=[sandbox_task_sg]}
  )
  AWS provisions a Fargate microVM (~20-30s cold start)
  ECS agent on microVM:
    → pulls sandbox image from ECR  (uses task_execution_role)
    → injects environment variables
    → starts container

Step 4 — Sandbox executes user code
  entrypoint.sh: iptables -A OUTPUT -d 169.254.169.254 -j DROP
  runner.py: reads JOB_PAYLOAD, runs code (shell/python/script)
  stdout/stderr → CloudWatch Logs (/codesandbox/sandbox/sandbox/{task_id})

Step 5 — Worker streams logs
  Worker polls CloudWatch logs.filter_log_events() every 2s
  For each new log line:
    → redis.publish("logs:{job_id}", json)         # real-time WebSocket stream
    → redis.rpush("logs:{job_id}:history", json)   # replay buffer

Step 6 — Job completes
  Fargate task exits → ECS task reaches STOPPED state
  Worker reads exit code from task.containers[0].exitCode
  Worker uploads to S3:
    flights/{job_id}/stdout.log
    flights/{job_id}/stderr.log
    flights/{job_id}/metadata.json
  Worker generates pre-signed URL (24h)
  Worker: redis HSET status=completed, exit_code=0, artifacts_url=...
  Worker: sqs.delete_message()   ← message permanently removed
  Worker: redis.publish("logs:{job_id}", {terminal:true})  ← WebSocket closes

Step 7 — Client retrieves results
  GET /jobs/{id}  →  reads Redis hash  →  returns status + artifacts_url
  WS /jobs/{id}/logs  →  gets history from Redis list  →  streams live if still running
  GET /jobs/{id}/artifacts  →  returns pre-signed S3 URL
```

---

## 5. Terraform Module Structure

```
terraform/
├── envs/
│   └── aws/
│       ├── main.tf          ← root module: wires all child modules together
│       ├── variables.tf     ← top-level inputs (project_name, region, image URI)
│       ├── outputs.tf       ← cluster ARN, queue URLs, bucket name, redis URL
│       └── terraform.tfvars.example
│
└── modules/
    ├── networking/          ← VPC, subnets, IGW, NAT, route tables, security groups
    │   ├── main.tf
    │   ├── variables.tf
    │   └── outputs.tf       → vpc_id, subnet IDs, security group IDs
    │
    ├── compute/             ← ECS cluster, task definition, IAM roles, Lambda reaper
    │   ├── main.tf
    │   ├── variables.tf
    │   └── outputs.tf       → cluster_arn, task_definition_arn, worker_role_arn
    │
    ├── queue/               ← SQS queues, DLQs, queue policies
    │   ├── main.tf
    │   ├── variables.tf
    │   └── outputs.tf       → high_queue_url, standard_queue_url, queue ARNs
    │
    ├── observability/       ← ElastiCache Redis
    │   ├── main.tf
    │   ├── variables.tf
    │   └── outputs.tf       → redis_url, redis_endpoint
    │
    └── storage/             ← S3 bucket, lifecycle, encryption, CloudWatch log groups
        ├── main.tf
        ├── variables.tf
        └── outputs.tf       → bucket_name, bucket_arn, log group names
```

**How modules talk to each other in `envs/aws/main.tf`:**

```hcl
module "networking" { ... }

module "storage" { ... }

module "compute" {
  sandbox_log_group    = module.storage.sandbox_log_group   # output of storage
  artifacts_bucket_arn = module.storage.bucket_arn          # output of storage
  redis_url            = module.observability.redis_url     # output of observability
}

module "queue" {
  worker_role_arn = module.compute.worker_role_arn           # output of compute
}

module "observability" {
  private_subnet_ids = module.networking.private_subnet_ids  # output of networking
  redis_sg_id        = module.networking.redis_sg_id         # output of networking
}
```

Terraform reads these references and automatically determines creation order — you never specify `depends_on` for modules unless there's a hidden dependency.

---

## 6. Terraform Dependency Order

Terraform builds a directed acyclic graph (DAG) from resource references and creates in topological order. Resources with no dependencies between them are created in parallel.

```
Phase 1 (parallel):
  aws_vpc
  aws_iam_role.task_execution
  aws_iam_role.sandbox_task
  aws_iam_role.worker
  aws_iam_role.reaper_lambda
  aws_sqs_queue.dlq["high"]
  aws_sqs_queue.dlq["standard"]
  aws_s3_bucket.artifacts

Phase 2 (parallel, depend on phase 1):
  aws_subnet.public[0,1]           depends on: vpc
  aws_subnet.private[0,1]          depends on: vpc
  aws_internet_gateway.main        depends on: vpc
  aws_security_group.*             depends on: vpc
  aws_eip.nat
  aws_iam_role_policy_attachment.*  depends on: iam roles
  aws_sqs_queue.jobs[*]            depends on: dlq arns

Phase 3 (parallel):
  aws_nat_gateway.main             depends on: igw + eip + public subnet
  aws_route_table.public           depends on: igw
  aws_elasticache_subnet_group     depends on: private subnets
  aws_cloudwatch_log_group.*
  aws_s3_bucket_*                  depends on: s3 bucket
  aws_ecs_cluster.main

Phase 4 (parallel):
  aws_route_table.private          depends on: nat gateway
  aws_elasticache_cluster.redis    depends on: subnet group + redis sg
  aws_ecs_task_definition.sandbox  depends on: iam roles + log group
  aws_lambda_function.reaper       depends on: iam role + ecs cluster

Phase 5:
  aws_route_table_association.*    depends on: route tables + subnets
  aws_cloudwatch_event_rule
  aws_sqs_queue_policy.*           depends on: queues + worker role

Phase 6:
  aws_cloudwatch_event_target      depends on: rule + lambda
  aws_lambda_permission            depends on: rule + lambda
```

**Total wall-clock time:** ~5-8 minutes, bottlenecked by:
- NAT Gateway: ~2 minutes to provision
- ElastiCache Redis: ~3-4 minutes to provision

---

## 7. Network Isolation — How It Works

Two layers enforce that sandbox code cannot reach internal infrastructure:

### Layer 1: Security Group (AWS level)

The `sandbox_task` SG has no egress rule covering `10.0.0.0/16`. AWS drops any packet from a sandbox task destined for a private IP in the VPC. This is enforced by the hypervisor — user code inside the container cannot bypass it.

```
Sandbox task tries to connect to Redis (10.0.10.x:6379)
  → Packet leaves container
  → Fargate hypervisor checks security group rules
  → No matching egress rule for 10.0.0.0/16:6379
  → Packet dropped. Connection times out.
```

### Layer 2: iptables (container level)

The sandbox `entrypoint.sh` drops the AWS metadata endpoint at the kernel level:

```bash
iptables -A OUTPUT -d 169.254.169.254 -j DROP   # EC2/Fargate metadata
iptables -A OUTPUT -d 169.254.170.2 -j DROP      # Fargate task credentials endpoint
```

Even if somehow a packet reached this IP (it's link-local, not routed through the VPC), the kernel drops it before it leaves the network interface. This prevents user code from calling `http://169.254.169.254/latest/meta-data/` to steal task credentials.

### Layer 3: IAM (API level)

The `sandbox_task_role` has zero policies attached. Even if code somehow exfiltrated AWS credentials (e.g. from another process), any AWS SDK call returns `AccessDenied`. There is no privilege to escalate from.

```
User code tries: import boto3; boto3.client('s3').list_buckets()
  → SDK fetches credentials from 169.254.170.2  → iptables DROP → timeout
  → Or: calls AWS API with task credentials  → AccessDenied (no policies)
```

---

## 8. Local vs AWS — Side-by-Side

| Concern | Local (Docker Compose) | AWS (Fargate) |
|---|---|---|
| **Queue** | LocalStack SQS (in-memory) | Real SQS |
| **Storage** | LocalStack S3 (in-memory) | Real S3 (AES-256, lifecycle) |
| **Redis** | Redis container | ElastiCache (managed, private subnet) |
| **Executor** | `DockerExecutor` — `docker.containers.run()` | `FargateExecutor` — `ecs.run_task()` |
| **Sandbox isolation** | Docker cgroups (CPU/memory) + iptables + `--cap-drop` | Fargate microVM (separate kernel) + SG + iptables + no IAM |
| **Network isolation** | `extra_hosts: 169.254.169.254 → 0.0.0.0` + iptables | SG blocks VPC CIDR + iptables + zero IAM |
| **Secret injection** | `env_file` (temp file, deleted after container start) | SSM Parameter Store SecureString, deleted after task exits |
| **Reaper** | `asyncio.wait_for()` in worker | `asyncio.wait_for()` + Lambda every 60s |
| **Log streaming** | Docker SDK `container.logs(stream=True)` | CloudWatch Logs `filter_log_events()` polling |
| **Cold start** | ~1s (Docker on local daemon) | ~20-30s (Fargate microVM) |
| **Concurrent job limit** | `MAX_CONCURRENT_JOBS=5` (semaphore) | AWS Fargate service quota (default 500 tasks/region) |
| **Auto-scaling** | None — fixed semaphore | Scale worker ECS service on SQS queue depth |
| **Cost** | Electricity | ~$0.01-0.05 per job (Spot pricing) |
| **One-command start** | `make up` | `terraform apply` + `make push-sandbox` |

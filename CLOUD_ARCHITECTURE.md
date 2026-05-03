# CodeSandbox — Simplified Cloud Architecture

> This document describes the **personal/dev** AWS deployment.
> The older `ARCHITECTURE.md` describes the prod-ready architecture before simplification (it's now stale and doesn't match the current Terraform).

---

## 1. Goals & non-goals

**Goals**
- Run the same code that runs locally, but on real AWS
- Cheap when idle (`~$0.50/mo`), cheap when running (`~$8-10/mo`)
- One-command start/stop, one-command teardown
- Same job execution model: ephemeral container per job

**Explicitly cut for personal use**
- No custom VPC, NAT Gateway, or multi-AZ — uses default VPC, single AZ
- No ALB / Route 53 — API exposed via task's public IP (changes on restart)
- No ElastiCache — Redis runs as a sidecar container (state lost on task restart)
- No DLQs, no reaper Lambda, no fine-grained IAM splits
- No CI/CD — you push images manually with `make push-all`

---

## 2. High-level diagram

```
                          ┌────────────── Your laptop ──────────────┐
                          │                                          │
                          │   $ curl http://<task-ip>:8000/jobs ...  │
                          │                                          │
                          └─────────────────────┬────────────────────┘
                                                │
                                                ▼
   ╔═══════════════════════════ AWS account ═══════════════════════════╗
   ║                                                                    ║
   ║   ┌──────── Default VPC, default subnets, public IPs ────────┐    ║
   ║   │                                                           │    ║
   ║   │   ┌──────── ECS Fargate task (always-on) ─────────┐      │    ║
   ║   │   │                                                 │      │    ║
   ║   │   │   ┌─────────┐  ┌─────────┐  ┌─────────┐        │      │    ║
   ║   │   │   │   api   │  │ worker  │  │  redis  │        │      │    ║
   ║   │   │   │  :8000  │  │ (poll)  │  │  :6379  │        │      │    ║
   ║   │   │   └────┬────┘  └────┬────┘  └────┬────┘        │      │    ║
   ║   │   │        │            │            │              │      │    ║
   ║   │   │        └────── localhost ────────┘              │      │    ║
   ║   │   │                                                 │      │    ║
   ║   │   └─────────────────┬───────────────────────────────┘      │    ║
   ║   │                     │                                       │    ║
   ║   │                     │ ecs:RunTask (per job)                 │    ║
   ║   │                     ▼                                       │    ║
   ║   │   ┌────────── Sandbox Fargate task (ephemeral) ──────┐    │    ║
   ║   │   │   one container, one job, exits when done         │    │    ║
   ║   │   └──────────────────────────────────────────────────┘    │    ║
   ║   │                                                           │    ║
   ║   └───────────────────────────────────────────────────────────┘    ║
   ║                                                                    ║
   ║   AWS-managed services (outside VPC, accessed via internet egress):║
   ║   ┌────────┐    ┌────────┐    ┌────────┐    ┌──────────────────┐  ║
   ║   │  SQS   │    │   S3   │    │  ECR   │    │ CloudWatch Logs  │  ║
   ║   └────────┘    └────────┘    └────────┘    └──────────────────┘  ║
   ║                                                                    ║
   ╚════════════════════════════════════════════════════════════════════╝
```

---

## 3. Components

### 3.1 ECR (Elastic Container Registry)

Three repositories, one per Docker image:
| Repo | Built from | Pushed by |
|------|-----------|-----------|
| `codesandbox-api` | `./api/Dockerfile` | `make push-api` |
| `codesandbox-worker` | `./worker/Dockerfile` (project root context) | `make push-worker` |
| `codesandbox-sandbox` | `./sandbox/Dockerfile` | `make push-sandbox-aws` |

ECR holds the images. ECS pulls them when launching tasks. Cost: a few cents/mo.

### 3.2 ECS Cluster + Tasks

**One Fargate cluster** named `codesandbox-cluster`. Two task definitions:

**(a) Service task** — always-on, three containers in one task:

```
┌────────── service task (one task, three containers) ──────────┐
│                                                                │
│   redis container                                              │
│      └─ redis:7-alpine, listens on 127.0.0.1:6379              │
│                                                                │
│   api container                                                │
│      ├─ uvicorn on 0.0.0.0:8000, reachable from internet       │
│      ├─ env: REDIS_URL=redis://localhost:6379                  │
│      ├─ env: SQS_HIGH_QUEUE_URL, SQS_STANDARD_QUEUE_URL        │
│      └─ depends_on: redis                                      │
│                                                                │
│   worker container                                             │
│      ├─ python -m worker.main                                  │
│      ├─ env: ENVIRONMENT=aws  → uses FargateExecutor           │
│      ├─ env: ECS_CLUSTER_ARN, TASK_DEFINITION_ARN              │
│      ├─ env: SUBNET_IDS, SECURITY_GROUP_IDS                    │
│      └─ depends_on: redis                                      │
└────────────────────────────────────────────────────────────────┘
```
All three share the task's network namespace, so `localhost` works between them.

**(b) Sandbox task definition** — registered but not running. The worker calls `ecs:RunTask` against this task def for every job submitted.

### 3.3 ECS Service

Manages the always-on service task:
- `desired_count = 0` initially (service exists, no tasks running)
- `make start` → updates to `desired_count = 1`
- `make stop` → updates to `desired_count = 0`
- `lifecycle.ignore_changes = [desired_count]` so Terraform doesn't fight your manual scaling

### 3.4 Networking (default VPC)

Uses the default VPC and its default subnets. No NAT, no IGW configured by us — they exist by default in any AWS account.

**Two security groups:**

| SG | Inbound | Outbound |
|----|---------|----------|
| `service-sg` | TCP 8000 from `0.0.0.0/0` | all |
| `sandbox-sg` | none | all |

Tasks get **public IPs** (`assign_public_ip = true`). The API is reached directly via that public IP. **The IP changes every time you `make start`** — run `make api-url` to print the current one.

### 3.5 SQS

Two standard queues:
- `codesandbox-jobs-high` — high-priority jobs
- `codesandbox-jobs-standard` — normal jobs

Long-poll via `receive_wait_time_seconds = 20`. No DLQs in this version. The API enqueues, the worker consumes.

### 3.6 S3

One bucket: `codesandbox-artifacts-{account_id}`. Stores per-job artifacts (stdout, stderr, metadata.json) under `flights/{job_id}/`. Lifecycle rule expires objects after 7 days. Public access blocked.

### 3.7 CloudWatch Logs

Two log groups, both with 7-day retention:
- `/codesandbox/service` — api + worker + redis combined
- `/codesandbox/sandbox` — per-job sandbox container logs

`make logs-aws` tails the service log group.

### 3.8 IAM

Two roles, both used by ECS tasks:

| Role | Used by | Permissions |
|------|---------|-------------|
| `codesandbox-task-execution-role` | All tasks (ECS agent) | Pull from ECR, write to CloudWatch (managed `AmazonECSTaskExecutionRolePolicy`) |
| `codesandbox-service-role` | api + worker container | SQS send/receive, ECS RunTask/StopTask, S3 PutObject/GetObject, CloudWatch read |
| `codesandbox-sandbox-task-role` | sandbox task | None (sandbox has no AWS access) |

The sandbox task gets **no IAM permissions** — even if user code escapes, it can't read S3 or write to SQS. Defense in depth.

---

## 4. Request lifecycle

```
1. Client          → POST /jobs to http://<task-ip>:8000
2. api container   → validate, save Job to Redis (localhost), enqueue to SQS
3. api container   → return {job_id, status: QUEUED}
4. worker container→ long-poll SQS receives the message
5. worker          → check rate limit (Redis localhost), update Redis: status=RUNNING
6. worker          → call ecs:RunTask with sandbox task def + JOB_PAYLOAD env
7. ECS             → launches new sandbox Fargate task in parallel
8. sandbox         → reads JOB_PAYLOAD, executes user code, prints to stdout/stderr
9. sandbox         → exits (container reaped by ECS)
10. worker         → notes exit code, uploads stdout/stderr to S3
11. worker         → update Redis: status=COMPLETED, artifacts_url=...
12. worker         → delete SQS message
13. Client         → GET /jobs/{job_id} returns final state
```

Logs stream to CloudWatch as the sandbox runs. A WebSocket endpoint at
`/jobs/{job_id}/logs` streams them to clients via Redis pub/sub (same as in local).

---

## 5. Local vs AWS — what changes

| Thing | Local (docker-compose) | AWS |
|-------|-----------------------|-----|
| Job queue | LocalStack SQS | Real SQS |
| Artifacts | LocalStack S3 | Real S3 |
| Redis | `redis` compose service | Sidecar container in service task |
| API + worker | Two compose services | Two containers in one Fargate task |
| Sandbox spawn | Worker → Docker socket → local container | Worker → ECS API → Fargate task |
| API endpoint | `http://localhost:8000` | `http://<task-public-ip>:8000` (changes on restart) |
| `ENVIRONMENT` env var | `local` (selects DockerExecutor) | `aws` (selects FargateExecutor) |

The application code is **identical**. The only branch is in [worker/main.py](worker/main.py) where the `ENVIRONMENT` env var picks `DockerExecutor` vs `FargateExecutor`.

---

## 6. Cost breakdown

| Item | Idle (stopped) | Running 24/7 |
|------|----------------|--------------|
| ECS Fargate Spot service task (0.5 vCPU, 1 GB) | $0 | ~$8/mo |
| Sandbox Fargate Spot tasks (per-job, billed by second) | $0 | depends — typically pennies per job |
| SQS | $0 | free tier covers it |
| S3 storage + requests | $0.01-0.10/mo | $0.01-0.10/mo |
| CloudWatch logs (7-day retention) | $0.10-0.30/mo | $0.30-0.50/mo |
| ECR storage (3 images, ~150MB each) | ~$0.05/mo | ~$0.05/mo |
| Public IP (Fargate task) | $0 | included in Fargate price |
| **Total** | **~$0.30/mo** | **~$9/mo** |

`make stop` is your friend — kill the service when you're not using it.

---

## 7. Operations

### One-time setup

```bash
brew install hashicorp/tap/terraform
cd terraform/envs/aws && cp terraform.tfvars.example terraform.tfvars
cd -

make tf-init
make tf-apply       # creates all infra; service has 0 running tasks
make push-all       # builds + pushes 3 images to ECR
```

### Daily use

```bash
make start          # scale ECS service from 0 → 1
sleep 90            # wait for task to come up
make api-url        # prints http://X.X.X.X:8000

# do stuff against that URL
curl -X POST http://X.X.X.X:8000/jobs -H 'Content-Type: application/json' -d '...'

make logs-aws       # tail combined api+worker+redis logs
make status-aws     # show desired/running/pending counts

make stop           # scale back to 0 to stop billing
```

### After updating code

```bash
make push-api       # or push-worker / push-sandbox-aws
make stop && make start   # force ECS to pull the new image
```

(There's no rolling update — the service task is a singleton; just restart it.)

### Tear it all down

```bash
make tf-destroy     # deletes everything: ECR, S3, SQS, ECS, IAM, SGs
```

---

## 8. Limitations of this setup

| Limitation | Impact | Workaround for prod |
|------------|--------|---------------------|
| Redis state ephemeral | Lose job history on task restart | ElastiCache Serverless (~$15/mo) |
| API public IP changes | Need `make api-url` after every start | ALB + Route 53 (~$20/mo) |
| Single AZ | Outage = downtime | Multi-AZ subnets + ALB |
| No DLQ | Failed messages re-tried 3x then lost | Add DLQ in queue module |
| No autoscaling | Single Fargate task handles all traffic | Application Auto Scaling target tracking |
| Service task is single-tenant | One always-on task = single point of failure | Run ≥2 tasks, deduplicate Redis state |
| No CI/CD | Manual `make push-all` after code changes | GitHub Actions → ECR + ECS deployment |
| Worker IAM is broad | Has `ecs:RunTask` on `*` resource | Tighten to specific task family ARN |
| Sandbox image pulled cold | Each job's task does an ECR pull (~5-10s) | Use larger task with image pre-warmed |
| No metrics/alarms | No alerting on failures | CloudWatch dashboards + SNS alarms |

These are deliberate trade-offs. If you ever want any of them, the original prod-ready Terraform pattern is described in `ARCHITECTURE.md` (sections 3.2–3.4 and 3.10–3.11 specifically).

---

## 9. Where to look in the code

| What | File |
|------|------|
| Module wiring | [terraform/envs/aws/main.tf](terraform/envs/aws/main.tf) |
| Network resources | [terraform/modules/networking/main.tf](terraform/modules/networking/main.tf) |
| ECR + ECS + IAM | [terraform/modules/compute/main.tf](terraform/modules/compute/main.tf) |
| SQS | [terraform/modules/queue/main.tf](terraform/modules/queue/main.tf) |
| S3 + log groups | [terraform/modules/storage/main.tf](terraform/modules/storage/main.tf) |
| Outputs (used by Makefile) | [terraform/envs/aws/outputs.tf](terraform/envs/aws/outputs.tf) |
| Build/push/start/stop targets | [Makefile](Makefile) |
| Local-vs-AWS executor branch | [worker/main.py](worker/main.py) (`_build_executor`) |
| AWS sandbox spawn logic | [executor/fargate_executor.py](executor/fargate_executor.py) |

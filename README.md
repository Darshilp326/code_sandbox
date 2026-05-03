# CodeSandbox

A backend that accepts code-execution jobs over HTTP, runs each one in a fresh
isolated container, streams logs in real time, and stores a post-mortem
"flight recorder" in S3 — including a **browser-playable terminal recording**
of the session.

The agent is intentionally a placeholder (shell / python / script). The
infrastructure around it — queueing, isolation, ephemerality, observability —
is the point.

This README is the entry point. Two supporting documents:

- [ARCHITECTURE.md](ARCHITECTURE.md) — the *prod-grade* AWS architecture I'd
  build with no time pressure (custom VPC + private subnets + NAT +
  ElastiCache + Lambda reaper). It describes the target, not the code.
- [CLOUD_ARCHITECTURE.md](CLOUD_ARCHITECTURE.md) — the *simplified* AWS
  deployment that the Terraform in this repo actually creates, and the
  trade-offs taken to fit it on a personal AWS bill.

---

## Table of contents

1. [Quick start (local)](#quick-start-local)
2. [Quick start (AWS)](#quick-start-aws)
3. [Architecture](#architecture)
4. [Two executors — Docker (local) vs Fargate (AWS)](#two-executors--docker-local-vs-fargate-aws)
5. [Why the AWS deployment is intentionally simple](#why-the-aws-deployment-is-intentionally-simple)
6. [Deep-dives completed](#deep-dives-completed)
   - [#2 — Concurrency & Scheduling](#deep-dive-2--concurrency--scheduling)
   - [#3 — Observability & Flight Recorder](#deep-dive-3--observability--flight-recorder)
7. [Other deep-dive areas (partial)](#other-deep-dive-areas-partial)
8. [API reference](#api-reference)
9. [Stack decisions & tradeoffs](#stack-decisions--tradeoffs)
10. [Next steps with more time](#next-steps-with-more-time)
11. [Make targets reference](#make-targets-reference)

---

## Quick start (local)

```bash
git clone <repo>
cd code_sandbox
make up               # api / worker / redis / localstack / sandbox-builder

# in another terminal
make test             # submit a shell job
make test-python      # submit a python job
make status JOB_ID=<id>
```

Stream logs from a running job:

```bash
wscat -c ws://localhost:8000/jobs/<job_id>/logs
```

Open the asciinema replay of a finished job in your browser:

```
http://localhost:8000/jobs/<job_id>/replay
```

`make down` to stop everything.

---

## Quick start (AWS)

Prerequisites: AWS CLI configured (`aws sts get-caller-identity` should
work), Docker running locally, Terraform ≥ 1.6.

### One-time setup

```bash
cd terraform/envs/aws
cp terraform.tfvars.example terraform.tfvars   # edit if you want a different project name / region
cd -

make tf-init                                   # download providers
make tf-apply                                  # creates ECR / ECS / SQS / S3 / IAM / SGs (~3-5 min)
make push-all                                  # builds linux/amd64 images for api+worker+sandbox, pushes to ECR
```

### Daily use

```bash
make start              # scales the service from desired_count=0 to 1 (Fargate Spot)
                        # wait ~60-90s for the task to come up, pull images, become healthy
make api-url            # prints http://X.X.X.X:8000 (changes every restart)

# submit a job (use the URL from make api-url)
URL=http://X.X.X.X:8000
curl -X POST $URL/jobs -H 'Content-Type: application/json' -d '{
  "user_id": "alice",
  "priority": "high",
  "payload": { "type": "shell", "code": "echo hello && sleep 2 && echo done" }
}'

# fetch results once the job completes
curl $URL/jobs/<job_id>                        # job state
curl $URL/jobs/<job_id>/artifacts              # pre-signed S3 URLs for stdout / stderr / metadata / session.cast
open $URL/jobs/<job_id>/replay                 # in-browser asciinema replay

make logs-aws           # tail combined api + worker + redis CloudWatch logs
make status-aws         # desired / running / pending counts

make stop               # back to desired_count=0 — no further hourly charges
```

### After updating code

```bash
make push-api           # or push-worker / push-sandbox-aws (only the changed image)
make stop && make start # force ECS to pull the new :latest image
```

There's no rolling update — the service task is a singleton, so a stop/start
is the simplest way to redeploy. Build/push are independent (you can push
while the service is up).

### Tear it all down

```bash
make tf-destroy         # deletes ECR images, S3 bucket contents, SQS, ECS, IAM, SGs
```

---

## Architecture

```
                                ┌──────────────────────────────────────────┐
                                │                  Redis                    │
                                │  • token-bucket rate limit (Lua, atomic)  │
                                │  • pub/sub channel logs:{job_id}          │
                                │  • per-job state hash + log history list  │
                                └──────────────┬───────────────────────────┘
                                               │ pub/sub + state
              ┌─────────────┐                  │
              │   Client    │                  │
              │ HTTP / WS   │                  │
              └──────┬──────┘                  │
                     │ POST /jobs              │
                     │ GET  /jobs/{id}         │
                     │ GET  /jobs/{id}/artifacts
                     │ GET  /jobs/{id}/replay
                     │ WS   /jobs/{id}/logs    │
                     ▼                          │
              ┌─────────────┐  enqueue   ┌─────┴───────────────────────┐
              │ API Server  │───────────►│        SQS Queues           │
              │ (FastAPI)   │            │  codesandbox-jobs-high      │
              │  port 8000  │◄───────────│  codesandbox-jobs-standard  │
              └─────────────┘  state read└──────────┬──────────────────┘
                                                    │ poll high first
                                                    ▼
                                       ┌─────────────────────────────┐
                                       │          Worker             │
                                       │ • SQS long-poll consumer    │
                                       │ • asyncio.Semaphore(MAX=5)  │
                                       │ • per-user rate-limit gate  │
                                       │ • HealthChecker watcher     │
                                       └────────────┬────────────────┘
                                                    │ executor.run(job)
                                       ┌────────────┴────────────────┐
                                       │      Executor (pluggable)   │
                                       │ DockerExecutor   (local)    │
                                       │ FargateExecutor  (AWS)      │
                                       └────────────┬────────────────┘
                                                    │ launch
                                                    ▼
                                       ┌─────────────────────────────┐
                                       │      Sandbox container      │
                                       │ • iptables drops AWS IMDS   │
                                       │ • cap_drop=ALL              │
                                       │ • asciinema rec → .cast     │
                                       │ • runner.py → user code     │
                                       └────────────┬────────────────┘
                                                    │ artifacts on completion
                                                    ▼
                                       ┌─────────────────────────────┐
                                       │              S3              │
                                       │  flights/{job_id}/           │
                                       │    stdout.log                │
                                       │    stderr.log                │
                                       │    metadata.json             │
                                       │    session.cast              │
                                       └─────────────────────────────┘
```

The codebase is split across these top-level directories:

| Directory | What lives there |
|-----------|------------------|
| [api/](api/) | FastAPI app — routes, models, Redis-backed job store, WebSocket log streaming |
| [worker/](worker/) | SQS consumer, rate limiter, executor wiring, signal handling |
| [executor/](executor/) | `BaseExecutor` interface + `DockerExecutor` and `FargateExecutor` implementations |
| [sandbox/](sandbox/) | Container image that actually runs user code (Dockerfile, entrypoint, runner) |
| [observability/](observability/) | `HealthChecker` (wired into the worker for hung-VM detection) |
| [terraform/](terraform/) | IaC for the AWS deployment — `envs/aws` root + reusable `modules/*` |
| [scripts/](scripts/) | `localstack-init.sh` — creates SQS queues + S3 bucket on `make up` |

For the deeper request lifecycle, see "Request Lifecycle" in
[ARCHITECTURE.md §4](ARCHITECTURE.md). For what AWS resources actually exist
and why, see [CLOUD_ARCHITECTURE.md](CLOUD_ARCHITECTURE.md).

---

## Two executors — Docker (local) vs Fargate (AWS)

Both implementations satisfy a single [`BaseExecutor`](executor/base.py)
interface:

```python
class BaseExecutor:
    async def run(self, job, log_callback, on_started=None) -> ExecutionResult
    async def kill(self, executor_id: str) -> None
    async def is_alive(self, executor_id: str) -> bool
```

Worker code is therefore identical in both deployments. The choice of
executor is driven by the `ENVIRONMENT` env var (`local` vs `aws`) in
[worker/main.py](worker/main.py).

### DockerExecutor — [executor/docker_executor.py](executor/docker_executor.py)

Used in local development. The worker mounts the host Docker socket and calls
the Docker SDK directly.

How it runs a job:

1. Splits user-supplied env vars into plain vs secret (any key containing
   `SECRET`/`TOKEN`/`KEY`/`PASSWORD` is written to a tmp file passed via
   `--env-file`, then unlinked once Docker has read it).
2. `docker run` with `cap_drop=ALL`, `cap_add=NET_RAW`, `no-new-privileges`,
   `tmpfs /tmp`, IMDS hosts mapped to `0.0.0.0`, and `tty=True` (so asciinema
   can mirror its PTY output).
3. Calls `on_started(container.id)` immediately so the worker's
   `HealthChecker` can begin polling.
4. Streams `container.logs(stream=True, follow=True)` line-by-line into the
   worker's `log_callback`, which fan-outs to Redis pub/sub.
5. On exit, `container.get_archive("/workspace/session.cast")` to copy the
   asciinema recording out, then uploads `stdout.log` / `stderr.log` /
   `metadata.json` / `session.cast` to S3 (LocalStack in dev).
6. `container.remove(force=True)` to destroy the env.

### FargateExecutor — [executor/fargate_executor.py](executor/fargate_executor.py)

Used in the AWS deployment. The worker calls `ecs:RunTask` per job using a
pre-registered Fargate task definition.

How it runs a job:

1. Same secret-vs-plain split, but secrets are written to **SSM Parameter
   Store** as `SecureString` and referenced from the ECS task's `secrets`
   block — the ECS agent injects them at runtime; they never appear in the
   task definition or in CloudWatch.
2. **Generates a pre-signed S3 PUT URL** for `flights/{job_id}/session.cast`
   and passes it as the `SESSION_CAST_UPLOAD_URL` env var. This lets the
   sandbox upload its recording without holding any AWS credentials.
3. `ecs.run_task(...)` against the sandbox task definition with task tags
   `sandbox=true` / `job_id=...` / `user_id=...` (these are the hooks a
   reaper Lambda would filter on — see "Next steps").
4. Calls `on_started(task_arn)` once `RunTask` returns.
5. Polls `describe_tasks` until `lastStatus == RUNNING`, then polls
   CloudWatch Logs (`get_log_events` against the awslogs stream) and
   forwards each event to the same `log_callback` the Docker path uses.
6. On task stop, reads the container's `exitCode`, then `head_object`s S3 to
   confirm the sandbox managed to upload `session.cast` (records the result
   in `metadata.json` as `has_session_replay`).
7. Cleans up the SSM parameters.
8. Fargate auto-destroys the task when it stops — no explicit teardown.

### Why pre-signed PUT URLs (rather than giving the sandbox an IAM role)

The sandbox task role at
[terraform/modules/compute/main.tf](terraform/modules/compute/main.tf) has
**zero policies attached**. Even if user code runs `aws s3 cp ...` inside
the sandbox, every API call fails with `AccessDenied`.

The sandbox still needs to upload `session.cast` though, so the worker mints
a pre-signed PUT URL on its side (where it has S3 write perms) and passes
the URL as an env var. The sandbox `curl --upload-file`s to it. No creds in
the container; no privilege escalation possible. The plumbing is
format-agnostic — `.cast` today, screenshots / video tomorrow.

---

## Why the AWS deployment is intentionally simple

The "production-grade" architecture documented in
[ARCHITECTURE.md](ARCHITECTURE.md) (custom VPC + NAT + private subnets +
ElastiCache + Lambda reaper + DLQs) is the *target*. The Terraform in this
repo deploys a deliberately simpler variant described in
[CLOUD_ARCHITECTURE.md](CLOUD_ARCHITECTURE.md).

The simplifications and why each is OK for a take-home submission:

| Production design | This repo deploys | Why simpler is fine here |
|-------------------|-------------------|--------------------------|
| Custom VPC + public/private subnets + NAT Gateway | Default VPC, default subnets, public IPs | A custom VPC adds ~5 resources and ~$32/mo for the NAT alone, with no behavioural difference for the demo. The IMDS-blocking goal is still achieved at the container level (iptables in `entrypoint.sh`). |
| ElastiCache Redis with Multi-AZ | Redis as a sidecar in the service task | One less stateful AWS resource to provision and pay for. State is "lost on restart" — fine because state is per-job and short-lived. |
| ALB + Route 53 + ACM | Public IP on the Fargate task | The IP changes each restart; `make api-url` prints the current one. Fine for personal access, not fine for users with bookmarks. |
| Lambda reaper + EventBridge (60s cron) | SQS visibility timeout (660s) as a soft reaper | The reaper Lambda code exists at [reaper/lambda_function.py](reaper/lambda_function.py) but isn't in Terraform yet (see "Next steps"). Visibility timeout already protects against worker crashes. |
| DLQs with redrive policies | DLQs not configured | Acceptable for a demo where messages are short-lived; would add immediately for prod. |
| Per-tenant cluster / VPC | One shared cluster | Tenancy is via per-task IAM role + per-job SSM parameter prefix. Stronger isolation would be the next step. |

**Cost:** stopped (`make stop`) ≈ $0.50/mo for SQS + S3 + ECR storage.
Running (`make start`) ≈ $0.013/hr because the service task runs on
`FARGATE_SPOT`.

**Operate it with three Make targets:**

```bash
make push-all   # build + push 3 images to ECR (api, worker, sandbox)
make start      # scales ECS service to desired_count=1
make stop       # back to 0 — no further hourly charges
```

---

## Deep-dives completed

The challenge listed five platform deep-dive areas and asked us to "go deep
on at least two." We picked **#2 Concurrency & Scheduling** and
**#3 Observability & Flight Recorder**.

### Deep-dive #2 — Concurrency & Scheduling

How the system absorbs 50 simultaneous job submissions and dispatches them
fairly without dropping anything:

**Two-tier priority queues.** [terraform/modules/queue/main.tf](terraform/modules/queue/main.tf)
provisions `codesandbox-jobs-high` and `codesandbox-jobs-standard`. The
worker's `_poll_queues` in [worker/consumer.py](worker/consumer.py) always
tries the high queue first; only when it's empty does it touch standard. SQS
long polling (`receive_wait_time_seconds=20`) means an idle worker isn't
hammering the API.

**Bounded concurrency per worker process.**
`asyncio.Semaphore(MAX_CONCURRENT_JOBS)` in `JobConsumer` caps the number of
in-flight jobs. New messages still get pulled off SQS, but the actual
`executor.run(...)` waits on the semaphore. This means a burst of 50 jobs
doesn't OOM the worker — extra jobs queue (in-process) for a few seconds
behind the cap.

**Per-user token-bucket rate limiting.** [worker/rate_limiter.py](worker/rate_limiter.py)
runs a Lua script atomically inside Redis (so the check + decrement is one
network round trip and there's no TOCTOU between competing workers). When a
user trips the limit, we don't error or drop — we extend the SQS message's
visibility by 30 seconds and let it come back when the bucket refills.
Smooth backpressure instead of cliff failures.

**Failure modes considered:**

- Worker crashes mid-job → SQS visibility timeout (660s) re-delivers the message; another worker picks it up.
- All workers busy → messages sit in SQS (28-day retention).
- Rate-limited user spams jobs → messages cycle in/out of visibility, drained as quickly as the bucket allows.
- Bad/un-parseable message → logged and abandoned; would normally land in a DLQ but DLQs aren't wired up in this version (see "Next steps").

### Deep-dive #3 — Observability & Flight Recorder

Three sub-features delivered: real-time log streaming, post-mortem flight
recorder with browser-playable session replay, and a hung-VM health checker.

**Real-time log streaming.** Every line of stdout is published to a Redis
pub/sub channel `logs:{job_id}` and also appended to a Redis list
`logs:{job_id}:history`. The WebSocket route at
[api/routes/jobs.py](api/routes/jobs.py) opens with a replay of the history
list (so late subscribers see prior output), then subscribes to the live
channel, and finally closes when the job hits a terminal status. Idle
heartbeats every 30s keep the connection from being killed by intermediate
proxies.

**Flight recorder → S3.** On job completion, both executors upload to
`s3://.../flights/{job_id}/`:

| File | Contents |
|---|---|
| `stdout.log` | Captured output from the sandbox |
| `stderr.log` | Split out where possible. Docker `tty=True` mode merges streams — known compromise of asciinema-via-PTY recording |
| `metadata.json` | Exit code, duration, resource limits, `has_session_replay` flag |
| `session.cast` | Asciinema v2 recording of the entire terminal session, with timing |

**Browser-playable session replay.**
[sandbox/Dockerfile](sandbox/Dockerfile) installs `asciinema`;
[sandbox/entrypoint.sh](sandbox/entrypoint.sh) wraps the runner in
`asciinema rec --command "python3 /app/runner.py"`. The resulting `.cast`
file is uploaded to S3 — by `container.get_archive()` in the Docker path,
by `curl -T` against a pre-signed PUT URL in the Fargate path. The API
exposes:

- `GET /jobs/{id}/artifacts` — lists every artifact with **fresh**
  pre-signed URLs minted at request time (so URLs don't expire 24h after
  upload)
- `GET /jobs/{id}/replay` — returns an HTML page that embeds
  `asciinema-player`, pointing at a fresh pre-signed `session.cast` URL.
  Just open in a browser.

**Health-check / hung-VM detection.** The `HealthChecker` class at
[observability/health_checker.py](observability/health_checker.py) watches
each in-flight job. Both executors call an `on_started(executor_id)`
callback the moment the container/task is launched
([executor/base.py](executor/base.py)). The consumer registers a watcher
that:

1. Polls `executor.is_alive(executor_id)` every 5 seconds.
2. If the executor never reports alive within `startup_deadline_seconds`
   (60s), publishes `[health-check] Killing job — container did not start
   within 60s` to the Redis log channel and calls `executor.kill()`.
3. If it stays alive past `max_runtime_seconds` (job timeout + 30s buffer),
   same kill path with a different reason string.
4. If it observes a normal exit, ends cleanly without killing.

This is defense-in-depth — the Docker executor has its own
`asyncio.wait_for` timeout that usually fires first, but on Fargate where
PROVISIONING / PENDING hangs can drag on 3+ minutes, the
`startup_deadline_seconds` watcher is the primary mechanism.

**Verified end-to-end on AWS** during the test run:

- 268-byte `session.cast` uploaded by the sandbox itself with no AWS credentials in the task
- `metadata.json` correctly reports `has_session_replay: true`
- `GET /jobs/{id}/artifacts` returns all four artifacts with fresh URLs
- Worker log proves the wiring: `Launched Fargate task arn:...` then later `Job ... container no longer running — health watch ending`

Two real bugs surfaced during the AWS test and were fixed via Terraform:

1. The `/artifacts` endpoint needed `s3:ListBucket` (only `Get`/`Put` were granted to the service role originally).
2. The Fargate sandbox task definition needed `pseudoTerminal = true` — without a TTY, asciinema captures the .cast file fine but doesn't mirror to stdout, so CloudWatch never receives the output and `stdout.log` ends up empty.

Both fixes are in the Terraform; a fresh `terraform apply` of this codebase
gets you a correct deployment.

---

## Other deep-dive areas (partial)

Honest about what's not finished:

- **#1 High-Performance Networking** — the documented prod design (custom
  VPC + private subnets + locked-down egress in
  [ARCHITECTURE.md §3.5](ARCHITECTURE.md#35-security-groups)) isn't what's
  deployed. IMDS blocking via iptables in `entrypoint.sh` does work. Proxy
  / IP rotation is not implemented.
- **#4 Cost Control & Efficiency** — `FARGATE_SPOT` is the default (verified
  during the test run). The reaper Lambda exists at
  [reaper/lambda_function.py](reaper/lambda_function.py) with full kill
  logic, but **is not deployed** — needs Terraform for the Lambda + IAM +
  EventBridge rule. SQS visibility timeout is the current safety net.
- **#5 Security & Multi-tenancy** — sandbox task role has zero policies
  (good); per-job SSM parameter prefix isolates secrets between jobs (good);
  secret-keyword detection in the executor avoids leaking credentials into
  env vars (good). Multi-tenancy beyond that (per-tenant cluster / VPC / S3
  prefix policies) is not implemented.

---

## API reference

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/jobs` | Submit a new job. Rate-limited per `user_id`. |
| `GET`  | `/jobs/{id}` | Current state of a job. |
| `GET`  | `/jobs/{id}/artifacts` | All S3 artifacts with fresh pre-signed URLs (1h). |
| `GET`  | `/jobs/{id}/replay` | HTML page with `asciinema-player` embedded — opens the session replay. |
| `WS`   | `/jobs/{id}/logs` | WebSocket. Replays history, then streams live, closes on terminal status. |
| `GET`  | `/health` | Liveness check — confirms Redis connectivity. |

Job submission payload:

```json
{
  "user_id": "alice",
  "priority": "high",
  "payload": {
    "type": "shell",
    "code": "echo hello && sleep 2 && echo done",
    "env": { "MY_VAR": "value", "MY_SECRET_TOKEN": "redacted-on-injection" },
    "resources": { "cpu": 0.5, "memory_mb": 512, "timeout_seconds": 60 }
  }
}
```

---

## Stack decisions & tradeoffs

| Decision | Chose | Alternative | Why |
|----------|-------|-------------|-----|
| Queue | SQS | Kafka, RabbitMQ | No broker to operate; visibility timeout is a free reaper mechanism; managed by AWS. |
| Rate limiting | Redis Lua | App-level locks, sliding window | Atomic Lua script avoids race conditions across N workers. |
| Log streaming | Redis pub/sub + history list | Kafka, SSE-only, attach-to-container | Redis is already in the stack; pub/sub is zero-config; the history list solves late-subscriber problem cleanly. |
| Local executor isolation | Docker + iptables + cap_drop | gVisor, Firecracker | Fastest to iterate; same image runs in both modes. |
| AWS executor isolation | Fargate | EC2 + Docker, Firecracker | Fargate is Firecracker under the hood — per-task micro-VM; no node management; FARGATE_SPOT cuts cost ~70%. |
| State store | Redis | DynamoDB, Postgres | Already in the stack for pub/sub; sufficient for ephemeral per-job state. |
| Session replay format | asciinema `.cast` | Video / screenshots | Tiny (~268 B per 4s job), structured JSON, has a clean web player. For a real Computer Use agent, swap to screenshots/video — the upload plumbing is format-agnostic. |
| IaC | Terraform | CDK, Pulumi | Widest evaluator familiarity; no language runtime. |

---

## Next steps with more time

Ranked by impact:

1. **Deploy the reaper Lambda.** The code is at
   [reaper/lambda_function.py](reaper/lambda_function.py); add
   `aws_lambda_function`, `aws_iam_role` for the lambda, and an
   `aws_cloudwatch_event_rule` (60s cron) in
   [terraform/modules/compute/](terraform/modules/compute/) — about 30 lines
   of HCL. Closes the cost-control deep-dive.

2. **DLQ wiring.** Add a redrive policy to both queues (max 3 receives →
   DLQ); add a CloudWatch alarm on DLQ depth. The DLQ queues already exist
   in [scripts/localstack-init.sh](scripts/localstack-init.sh); they just
   aren't referenced as redrive targets in the queue module.

3. **Fix Fargate CloudWatch log race.** The first ~2 lines of stdout
   currently get lost on Fargate because the awslogs driver creates the log
   stream lazily after the first flush, and our `get_log_events` poller is
   already past the stream's start by then. Switch to `start_query` (Logs
   Insights) or implement proper retry-with-stale-token semantics.

4. **Real Computer Use agent.** Swap the placeholder runner for a
   Playwright script driving a headless browser. Replace asciinema with
   `page.screenshot()` per step or `recordVideo`. The pre-signed PUT URL
   plumbing carries the new format unchanged — just change the
   `Content-Type` and the viewer page from `asciinema-player` to a
   `<video>` tag.

5. **Custom VPC + private subnets.** Move the Fargate tasks into private
   subnets behind a NAT gateway with an egress allowlist (only `0.0.0.0/0:80,443,53`).
   Closes the networking deep-dive properly. The exact module layout I'd
   build is sketched in [ARCHITECTURE.md §3.1–3.5](ARCHITECTURE.md). Adds
   ~$32/mo for the NAT.

6. **Warm pool of pre-provisioned Fargate tasks.** Cuts the ~30s cold start
   by keeping a small pool of idle tasks tagged `pool=warm`; the worker
   grabs one from the pool instead of `RunTask`-ing a fresh one.
   Time-to-task: ~2s instead of ~30s. Bonus answer for cost-control.

7. **IP rotation / geo proxy.** A Squid layer in the sandbox's egress path
   with rotating residential IPs — the bonus part of the networking
   deep-dive ("simulate different geographic locations").

8. **Per-tenant isolation.** Per-tenant ECS cluster (or at minimum
   per-tenant SG) and per-tenant S3 prefix with bucket-policy enforcement.
   Multi-tenancy hardening for #5.

9. **CI/CD.** GitHub Actions: on push, run tests, build images, push to ECR,
   call `aws ecs update-service --force-new-deployment`. Replaces the manual
   `make push-all` loop.

10. **Auto-scaling the worker.** Application Auto Scaling target tracking
    against SQS `ApproximateNumberOfMessagesVisible`. Right now the worker
    is a singleton; under sustained load you'd want it to scale out.

---

## Make targets reference

`make help` prints the live list. Curated table:

### Local (Docker Compose)

| Target | What it does |
|--------|--------------|
| `make up` | Build sandbox image, start api / worker / redis / localstack |
| `make down` | Stop all local services |
| `make logs` | Tail logs for all local services |
| `make logs-api` / `make logs-worker` | Tail one service's logs |
| `make test` | Submit a sample shell job to `localhost:8000` |
| `make test-python` | Submit a sample python job |
| `make status JOB_ID=<id>` | Fetch a job's state |
| `make health` | Hit `/health` against the local API |
| `make clean` | Stop services, remove volumes, drop the sandbox image |

### AWS (Terraform + ECR + ECS)

| Target | What it does |
|--------|--------------|
| `make tf-init` | Initialize Terraform (run once) |
| `make tf-plan` | Preview infra changes |
| `make tf-apply` | Create / update AWS infra (ECR, ECS, SQS, S3, IAM, SGs) |
| `make tf-destroy` | Tear it all down (interactive prompt) |
| `make nuke` | Tear it all down with no prompt — also stops the service first |
| `make ecr-login` | `docker login` against ECR for this account |
| `make push-api` / `push-worker` / `push-sandbox-aws` | Build (linux/amd64) + push one image |
| `make push-all` | All three in sequence |
| `make start` | Scale ECS service to `desired_count=1` |
| `make stop` | Scale ECS service to `desired_count=0` (no more hourly billing) |
| `make api-url` | Print the running task's public URL (changes every restart) |
| `make status-aws` | Show desired / running / pending counts |
| `make logs-aws` | Tail combined api+worker+redis CloudWatch logs |


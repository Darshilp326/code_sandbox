.PHONY: help up down build logs test clean sandbox-build \
	tf-init tf-plan tf-apply tf-destroy \
	ecr-login push-api push-worker push-sandbox-aws push-all \
	start stop status-aws api-url logs-aws

SANDBOX_IMAGE := codesandbox/sandbox:latest
AWS_REGION := us-east-1
TF_DIR := terraform/envs/aws

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-22s\033[0m %s\n", $$1, $$2}'

# ============================================================================
# Local development
# ============================================================================

sandbox-build: ## Build the sandbox Docker image
	docker build -t $(SANDBOX_IMAGE) ./sandbox

up: sandbox-build ## Start the full local stack
	docker compose up --build -d
	@sleep 5
	@docker compose ps
	@echo ""
	@echo "API ready at: http://localhost:8000"

down: ## Stop all local services
	docker compose down

logs: ## Tail logs for all local services
	docker compose logs -f

logs-api: ## Tail local API logs
	docker compose logs -f api

logs-worker: ## Tail local worker logs
	docker compose logs -f worker

test: ## Submit a test shell job (local)
	curl -s -X POST http://localhost:8000/jobs \
	  -H "Content-Type: application/json" \
	  -d '{"user_id":"test-user","priority":"high","payload":{"type":"shell","code":"echo Hello && sleep 2 && echo Done"}}' \
	  | python3 -m json.tool

test-python: ## Submit a test Python job (local)
	curl -s -X POST http://localhost:8000/jobs \
	  -H "Content-Type: application/json" \
	  -d '{"user_id":"test-user","priority":"standard","payload":{"type":"python","code":"import sys\nprint(sys.version)"}}' \
	  | python3 -m json.tool

status: ## Check job status (usage: make status JOB_ID=<id>)
	curl -s http://localhost:8000/jobs/$(JOB_ID) | python3 -m json.tool

health: ## Check local API health
	curl -s http://localhost:8000/health | python3 -m json.tool

clean: ## Remove local containers, volumes, and built images
	docker compose down -v --remove-orphans
	docker rmi $(SANDBOX_IMAGE) 2>/dev/null || true

# ============================================================================
# AWS deployment
# ============================================================================

tf-init: ## Initialize Terraform
	cd $(TF_DIR) && terraform init

tf-plan: ## Plan Terraform changes
	cd $(TF_DIR) && terraform plan

tf-apply: ## Apply Terraform (creates ECR repos, ECS cluster, SQS, S3, etc.)
	cd $(TF_DIR) && terraform apply

tf-destroy: ## Destroy ALL AWS infrastructure (prompts for confirmation)
	cd $(TF_DIR) && terraform destroy

nuke: ## Destroy ALL AWS infrastructure with NO prompt — be careful
	@echo "Stopping service first..."
	-@CLUSTER=$$($(TF_OUTPUTS) cluster_name) && \
		SERVICE=$$($(TF_OUTPUTS) service_name) && \
		aws ecs update-service --cluster $$CLUSTER --service $$SERVICE --desired-count 0 --region $(AWS_REGION) > /dev/null 2>&1 || true
	@echo "Destroying everything..."
	cd $(TF_DIR) && terraform destroy -auto-approve

# Read terraform outputs once and reuse
TF_OUTPUTS := cd $(TF_DIR) && terraform output -raw

ecr-login: ## Log in to ECR
	@AWS_ACCOUNT=$$($(TF_OUTPUTS) aws_account_id) && \
		aws ecr get-login-password --region $(AWS_REGION) | \
		docker login --username AWS --password-stdin $$AWS_ACCOUNT.dkr.ecr.$(AWS_REGION).amazonaws.com

push-api: ecr-login ## Build and push the API image to ECR
	@REPO=$$($(TF_OUTPUTS) ecr_api_repo_url) && \
		docker build --platform linux/amd64 -t $$REPO:latest ./api && \
		docker push $$REPO:latest

push-worker: ecr-login ## Build and push the worker image to ECR
	@REPO=$$($(TF_OUTPUTS) ecr_worker_repo_url) && \
		docker build --platform linux/amd64 -t $$REPO:latest -f worker/Dockerfile . && \
		docker push $$REPO:latest

push-sandbox-aws: ecr-login ## Build and push the sandbox image to ECR
	@REPO=$$($(TF_OUTPUTS) ecr_sandbox_repo_url) && \
		docker build --platform linux/amd64 -t $$REPO:latest ./sandbox && \
		docker push $$REPO:latest

push-all: push-sandbox-aws push-api push-worker ## Build and push all 3 images to ECR

start: ## Start the AWS service (scales ECS to 1 task) - costs ~$10/mo while running
	@CLUSTER=$$($(TF_OUTPUTS) cluster_name) && \
		SERVICE=$$($(TF_OUTPUTS) service_name) && \
		aws ecs update-service --cluster $$CLUSTER --service $$SERVICE --desired-count 1 --region $(AWS_REGION) > /dev/null && \
		echo "Service starting. Wait ~1-2 min, then run: make api-url"

stop: ## Stop the AWS service (scales ECS to 0 tasks) - $0 idle cost
	@CLUSTER=$$($(TF_OUTPUTS) cluster_name) && \
		SERVICE=$$($(TF_OUTPUTS) service_name) && \
		aws ecs update-service --cluster $$CLUSTER --service $$SERVICE --desired-count 0 --region $(AWS_REGION) > /dev/null && \
		echo "Service stopping."

api-url: ## Print the public URL of the running AWS API
	@CLUSTER=$$($(TF_OUTPUTS) cluster_name) && \
		SERVICE=$$($(TF_OUTPUTS) service_name) && \
		TASK=$$(aws ecs list-tasks --cluster $$CLUSTER --service-name $$SERVICE --region $(AWS_REGION) --query 'taskArns[0]' --output text) && \
		if [ "$$TASK" = "None" ] || [ -z "$$TASK" ]; then echo "No running task. Run: make start"; exit 1; fi && \
		ENI=$$(aws ecs describe-tasks --cluster $$CLUSTER --tasks $$TASK --region $(AWS_REGION) --query 'tasks[0].attachments[0].details[?name==`networkInterfaceId`].value' --output text) && \
		IP=$$(aws ec2 describe-network-interfaces --network-interface-ids $$ENI --region $(AWS_REGION) --query 'NetworkInterfaces[0].Association.PublicIp' --output text) && \
		echo "http://$$IP:8000"

status-aws: ## Show AWS service status
	@CLUSTER=$$($(TF_OUTPUTS) cluster_name) && \
		SERVICE=$$($(TF_OUTPUTS) service_name) && \
		aws ecs describe-services --cluster $$CLUSTER --services $$SERVICE --region $(AWS_REGION) \
			--query 'services[0].{desired:desiredCount,running:runningCount,pending:pendingCount}' --output table

logs-aws: ## Tail AWS service logs (api+worker+redis)
	aws logs tail /codesandbox/service --follow --region $(AWS_REGION)

output "cluster_name" { value = aws_ecs_cluster.main.name }
output "cluster_arn" { value = aws_ecs_cluster.main.arn }
output "service_name" { value = aws_ecs_service.main.name }
output "task_definition_arn" { value = aws_ecs_task_definition.sandbox.arn }
output "ecr_api_repo_url" { value = aws_ecr_repository.api.repository_url }
output "ecr_worker_repo_url" { value = aws_ecr_repository.worker.repository_url }
output "ecr_sandbox_repo_url" { value = aws_ecr_repository.sandbox.repository_url }

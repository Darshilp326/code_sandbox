output "vpc_id" { value = data.aws_vpc.default.id }
output "subnet_ids" { value = data.aws_subnets.default.ids }
output "service_sg_id" { value = aws_security_group.service.id }
output "sandbox_sg_id" { value = aws_security_group.sandbox.id }

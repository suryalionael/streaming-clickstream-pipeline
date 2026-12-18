output "bucket" {
  value = local.bucket
}

output "instance_id" {
  value = aws_instance.pipeline.id
}

output "dashboard_tunnel" {
  description = "Run this, then open http://localhost:8501"
  value       = "aws ssm start-session --region ${var.region} --target ${aws_instance.pipeline.id} --document-name AWS-StartPortForwardingSession --parameters portNumber=8501,localPortNumber=8501"
}

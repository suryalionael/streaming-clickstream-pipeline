terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.80"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.6"
    }
  }
}

provider "aws" {
  region = var.region

  default_tags {
    tags = { Project = local.name }
  }
}

locals {
  name   = "clickstream"
  bucket = var.bucket_name == "" ? aws_s3_bucket.lake[0].id : var.bucket_name
}

data "aws_vpc" "default" {
  default = true
}

data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

# --- Data lake ---

resource "aws_s3_bucket" "lake" {
  count         = var.bucket_name == "" ? 1 : 0
  bucket_prefix = "${local.name}-lake-"
  force_destroy = true # lets `terraform destroy` remove the demo data
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = local.bucket
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# --- App bundle, downloaded by the instance ---

data "archive_file" "app" {
  type        = "zip"
  source_dir  = "${path.module}/.."
  output_path = "${path.module}/app.zip"
  excludes    = ["infra/**", "docs/**", "tests/**", ".github/**", ".venv/**", "**/__pycache__/**"]
}

resource "aws_s3_object" "app" {
  bucket = local.bucket
  key    = "deploy/app.zip"
  source = data.archive_file.app.output_path
  etag   = data.archive_file.app.output_md5
}

# --- Compute ---

# No inbound rules: shell and dashboard access both go through SSM.
resource "aws_security_group" "pipeline" {
  name_prefix = "${local.name}-"
  description = "Clickstream pipeline, egress only"
  vpc_id      = data.aws_vpc.default.id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_instance" "pipeline" {
  ami                         = data.aws_ssm_parameter.al2023.insecure_value
  instance_type               = var.instance_type
  iam_instance_profile        = local.instance_profile
  vpc_security_group_ids      = [aws_security_group.pipeline.id]
  associate_public_ip_address = true

  # The auto-stop timer powers the box off; terminating also removes the disk.
  instance_initiated_shutdown_behavior = "terminate"

  root_block_device {
    volume_type = "gp3"
    volume_size = 30
  }

  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2 # containers are one hop further from IMDS
  }

  user_data = templatefile("${path.module}/user_data.sh", {
    bucket    = local.bucket
    region    = var.region
    max_hours = var.max_hours
  })

  tags = { Name = "${local.name}-pipeline" }

  depends_on = [aws_s3_object.app]

  lifecycle {
    ignore_changes = [ami]
  }
}

# --- Cost alarm ---

resource "aws_budgets_budget" "monthly" {
  count        = var.alert_email == "" ? 0 : 1
  name         = "${local.name}-monthly"
  budget_type  = "COST"
  limit_amount = "10"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.alert_email]
  }
}

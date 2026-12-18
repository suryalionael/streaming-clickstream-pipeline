# Skipped when instance_profile_name is set (AWS Academy labs can't create roles).

locals {
  create_role      = var.instance_profile_name == ""
  instance_profile = local.create_role ? aws_iam_instance_profile.pipeline[0].name : var.instance_profile_name
}

resource "aws_iam_role" "pipeline" {
  count       = local.create_role ? 1 : 0
  name_prefix = "${local.name}-"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "lake" {
  count = local.create_role ? 1 : 0
  name  = "lake-access"
  role  = aws_iam_role.pipeline[0].id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
        Resource = "arn:aws:s3:::${local.bucket}"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
        Resource = "arn:aws:s3:::${local.bucket}/*"
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "ssm" {
  count      = local.create_role ? 1 : 0
  role       = aws_iam_role.pipeline[0].name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_instance_profile" "pipeline" {
  count       = local.create_role ? 1 : 0
  name_prefix = "${local.name}-"
  role        = aws_iam_role.pipeline[0].name
}

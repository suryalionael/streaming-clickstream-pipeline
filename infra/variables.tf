variable "region" {
  type    = string
  default = "us-east-1"
}

variable "instance_type" {
  description = "Spark, Kafka and ZooKeeper need about 8 GB together"
  type        = string
  default     = "t3.large"
}

variable "instance_profile_name" {
  description = "Existing instance profile to use, e.g. LabInstanceProfile in AWS Academy. Empty creates a least-privilege role."
  type        = string
  default     = ""
}

variable "bucket_name" {
  description = "Existing bucket to use. AWS Academy blocks a read that Terraform's bucket resource needs, so labs create it with `aws s3 mb`. Empty creates one."
  type        = string
  default     = ""
}

variable "max_hours" {
  description = "The instance terminates itself this many hours after boot"
  type        = number
  default     = 3
}

variable "alert_email" {
  description = "Gets an email at 80% of a $10 monthly budget. Empty skips the budget."
  type        = string
  default     = ""
}

variable "name_prefix" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "isolated_subnet_ids" {
  type = list(string)
}

variable "instance_class" {
  type    = string
  default = "db.r6g.large"
}

variable "allocated_storage" {
  type    = number
  default = 100
}

variable "max_allocated_storage" {
  type    = number
  default = 500
}

variable "multi_az" {
  type    = bool
  default = true
}

variable "backup_retention_period" {
  type    = number
  default = 7
}

variable "db_name" {
  type    = string
  default = "selfhealingdb"
}

variable "eks_security_group_id" {
  description = "EKS cluster security group ID (allowed to connect)"
  type        = string
}

variable "environment" {
  type = string
}

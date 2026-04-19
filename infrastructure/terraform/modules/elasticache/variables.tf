variable "name_prefix" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "isolated_subnet_ids" {
  type = list(string)
}

variable "node_type" {
  type    = string
  default = "cache.r6g.large"
}

variable "num_cache_clusters" {
  type    = number
  default = 3
}

variable "engine_version" {
  type    = string
  default = "7.1"
}

variable "eks_security_group_id" {
  type = string
}

variable "environment" {
  type = string
}

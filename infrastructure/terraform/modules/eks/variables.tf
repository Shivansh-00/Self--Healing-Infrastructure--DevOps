variable "name_prefix" {
  type = string
}

variable "cluster_version" {
  type    = string
  default = "1.29"
}

variable "vpc_id" {
  type = string
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "system_instance_types" {
  type    = list(string)
  default = ["m6i.xlarge"]
}

variable "monitoring_instance_types" {
  type    = list(string)
  default = ["r6i.xlarge"]
}

variable "ml_instance_types" {
  type    = list(string)
  default = ["g5.xlarge"]
}

variable "app_instance_types" {
  type    = list(string)
  default = ["m6i.large"]
}

variable "app_min_size" {
  type    = number
  default = 3
}

variable "app_max_size" {
  type    = number
  default = 20
}

variable "app_desired_size" {
  type    = number
  default = 3
}

variable "enable_container_insights" {
  type    = bool
  default = true
}

variable "environment" {
  type = string
}

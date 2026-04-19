variable "name_prefix" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "broker_instance_type" {
  type    = string
  default = "kafka.m5.large"
}

variable "number_of_broker_nodes" {
  type    = number
  default = 3
}

variable "kafka_version" {
  type    = string
  default = "3.6.0"
}

variable "ebs_volume_size" {
  type    = number
  default = 100
}

variable "eks_security_group_id" {
  type = string
}

variable "environment" {
  type = string
}

bucket         = "self-healing-infra-production-tfstate"
key            = "production/terraform.tfstate"
region         = "us-east-1"
dynamodb_table = "self-healing-infra-production-tflock"
encrypt        = true

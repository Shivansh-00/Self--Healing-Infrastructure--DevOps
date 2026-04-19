bucket         = "self-healing-infra-dev-tfstate"
key            = "dev/terraform.tfstate"
region         = "us-east-1"
dynamodb_table = "self-healing-infra-dev-tflock"
encrypt        = true

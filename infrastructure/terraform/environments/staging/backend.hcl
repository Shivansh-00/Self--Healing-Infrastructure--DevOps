bucket         = "self-healing-infra-staging-tfstate"
key            = "staging/terraform.tfstate"
region         = "us-east-1"
dynamodb_table = "self-healing-infra-staging-tflock"
encrypt        = true

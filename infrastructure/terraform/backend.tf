# Backend configuration — populated per environment.
# Usage: terraform init -backend-config=environments/<env>/backend.hcl
terraform {
  backend "s3" {}
}

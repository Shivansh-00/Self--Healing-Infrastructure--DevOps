#!/usr/bin/env bash
# =============================================================================
# Bootstrap Terraform remote state backend (S3 + DynamoDB)
# Run ONCE before first `terraform init`.
# Usage: ./bootstrap-backend.sh <environment> [region]
# =============================================================================
set -euo pipefail

ENV="${1:?Usage: $0 <dev|staging|prod> [region]}"
REGION="${2:-us-east-1}"
PROJECT="self-healing-infra"
BUCKET="${PROJECT}-tfstate-${ENV}-$(aws sts get-caller-identity --query Account --output text)"
TABLE="${PROJECT}-tflock-${ENV}"

echo "==> Creating S3 state bucket: ${BUCKET}"
if aws s3api head-bucket --bucket "${BUCKET}" 2>/dev/null; then
  echo "    Bucket already exists, skipping."
else
  aws s3api create-bucket \
    --bucket "${BUCKET}" \
    --region "${REGION}" \
    $([ "${REGION}" != "us-east-1" ] && echo "--create-bucket-configuration LocationConstraint=${REGION}")

  aws s3api put-bucket-versioning \
    --bucket "${BUCKET}" \
    --versioning-configuration Status=Enabled

  aws s3api put-bucket-encryption \
    --bucket "${BUCKET}" \
    --server-side-encryption-configuration \
      '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"aws:kms"},"BucketKeyEnabled":true}]}'

  aws s3api put-public-access-block \
    --bucket "${BUCKET}" \
    --public-access-block-configuration \
      "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

  echo "    Bucket created with versioning + KMS encryption + public access blocked."
fi

echo "==> Creating DynamoDB lock table: ${TABLE}"
if aws dynamodb describe-table --table-name "${TABLE}" --region "${REGION}" >/dev/null 2>&1; then
  echo "    Table already exists, skipping."
else
  aws dynamodb create-table \
    --table-name "${TABLE}" \
    --attribute-definitions AttributeName=LockID,AttributeType=S \
    --key-schema AttributeName=LockID,KeyType=HASH \
    --billing-mode PAY_PER_REQUEST \
    --region "${REGION}" \
    --tags Key=Project,Value="${PROJECT}" Key=Environment,Value="${ENV}"

  aws dynamodb wait table-exists --table-name "${TABLE}" --region "${REGION}"
  echo "    Table created."
fi

echo ""
echo "==> Backend ready. Add the following to your backend config:"
echo ""
cat <<EOF
terraform {
  backend "s3" {
    bucket         = "${BUCKET}"
    key            = "${PROJECT}/${ENV}/terraform.tfstate"
    region         = "${REGION}"
    dynamodb_table = "${TABLE}"
    encrypt        = true
  }
}
EOF

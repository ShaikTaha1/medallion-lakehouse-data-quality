# Reference AWS Terraform blueprint mirroring the Azure ADLS Gen2 medallion zones.

terraform {
  required_version = ">= 1.6.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

variable "bucket_prefix" {
  type    = string
  default = "medallion-lakehouse"
}

resource "aws_s3_bucket" "zones" {
  for_each = toset(["bronze", "silver", "gold", "quarantine"])
  bucket   = "${var.bucket_prefix}-${each.value}"
}

resource "aws_s3_bucket_public_access_block" "zones" {
  for_each                = aws_s3_bucket.zones
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "zones" {
  for_each = aws_s3_bucket.zones
  bucket   = each.value.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_glue_catalog_database" "lakehouse" {
  name = "medallion_lakehouse_db"
}

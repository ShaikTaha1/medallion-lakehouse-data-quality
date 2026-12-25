# Reference GCP Terraform blueprint mirroring the Azure & AWS medallion zones.

terraform {
  required_version = ">= 1.6.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
}

variable "project_id" {
  type = string
}

variable "region" {
  type    = string
  default = "northamerica-northeast2" # Toronto
}

resource "google_storage_bucket" "zones" {
  for_each                    = toset(["bronze", "silver", "gold", "quarantine"])
  name                        = "${var.project_id}-lakehouse-${each.value}"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
}

resource "google_bigquery_dataset" "gold_marts" {
  dataset_id = "medallion_gold"
  location   = var.region
}

# Reference Terraform blueprint for deploying the Medallion Lakehouse layers on Azure.
# Adapt resource names, region, and remote state backend before running `terraform apply`.

terraform {
  required_version = ">= 1.6.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }
}

provider "azurerm" {
  features {}
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "location" {
  type    = string
  default = "canadacentral"
}

variable "storage_account_name" {
  type        = string
  description = "Globally unique lowercase storage account name (3-24 chars)."
}

resource "azurerm_resource_group" "lakehouse" {
  name     = "rg-medallion-lakehouse-${var.environment}"
  location = var.location
  tags = {
    workload   = "medallion-lakehouse"
    managed_by = "terraform"
  }
}

resource "azurerm_storage_account" "adls" {
  name                     = var.storage_account_name
  resource_group_name      = azurerm_resource_group.lakehouse.name
  location                 = azurerm_resource_group.lakehouse.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true
  min_tls_version          = "TLS1_2"
  public_network_access_enabled = false
}

resource "azurerm_storage_data_lake_gen2_filesystem" "medallion_zone" {
  for_each           = toset(["bronze", "silver", "gold", "quarantine"])
  name               = each.value
  storage_account_id = azurerm_storage_account.adls.id
}

output "storage_account_id" {
  value = azurerm_storage_account.adls.id
}

output "zones" {
  value = [for fs in azurerm_storage_data_lake_gen2_filesystem.medallion_zone : fs.name]
}

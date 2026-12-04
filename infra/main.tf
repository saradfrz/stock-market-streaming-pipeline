terraform {
  required_version = ">= 1.9, < 2.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "= 4.35.0"
    }
  }
}

provider "azurerm" {
  features {}
  resource_provider_registrations = "none"
}

data "azurerm_client_config" "current" {}

variable "location" {
  type        = string
  description = "Azure region selected by the launcher."
}

variable "node_vm_size" {
  type = string
}

locals {
  group = "rg-market-streaming"
  tags  = { project = "stock-market-streaming-pipeline", environment = "student-project" }
}

resource "azurerm_resource_group" "project" {
  name     = local.group
  location = var.location
  tags     = local.tags
}

resource "azurerm_storage_account" "lake" {
  name                            = "market${substr(sha256(lower(data.azurerm_client_config.current.subscription_id)), 0, 18)}"
  location                        = azurerm_resource_group.project.location
  resource_group_name             = azurerm_resource_group.project.name
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  account_kind                    = "StorageV2"
  is_hns_enabled                  = true
  allow_nested_items_to_be_public = false
  tags                            = local.tags
}

resource "azurerm_storage_container" "filesystem" {
  for_each              = toset(["data", "checkpoints", "exports"])
  name                  = each.key
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

resource "azurerm_kubernetes_cluster" "streaming" {
  name                = "aks-market-streaming"
  location            = azurerm_resource_group.project.location
  resource_group_name = azurerm_resource_group.project.name
  node_resource_group = "rg-market-streaming-nodes"
  dns_prefix          = "market-streaming"
  sku_tier            = "Free"
  oidc_issuer_enabled = true
  default_node_pool {
    name            = "system"
    node_count      = 1
    vm_size         = var.node_vm_size
    os_disk_type    = "Managed"
    os_disk_size_gb = 64
  }
  identity {
    type = "SystemAssigned"
  }
  network_profile {
    network_plugin      = "azure"
    network_plugin_mode = "overlay"
    load_balancer_sku   = "standard"
    outbound_type       = "loadBalancer"
  }
  tags = local.tags
}

output "storage_account" {
  value = azurerm_storage_account.lake.name
}
output "cluster" {
  value = azurerm_kubernetes_cluster.streaming.name
}

variable "deploy_principal_id" {
  type        = string
  default     = null
  description = "Optional GitHub OIDC service principal object ID for this ephemeral cluster."
}

resource "azurerm_role_assignment" "deploy_cluster_user" {
  count                = var.deploy_principal_id == null ? 0 : 1
  scope                = azurerm_kubernetes_cluster.streaming.id
  role_definition_name = "Azure Kubernetes Service Cluster User Role"
  principal_id         = var.deploy_principal_id
  principal_type       = "ServicePrincipal"
}

terraform {
  required_providers {
    kind = {
      source  = "tehcyx/kind"
      version = "~> 0.2.0"
    }
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.23.0"
    }
  }
}

provider "kind" {}

# 1. Provision the Ephemeral Local Lab Environment
resource "kind_cluster" "sandbox" {
  name           = "integration-lab-sandbox"
  wait_for_ready = true

  kind_config {
    kind        = "Cluster"
    api_version = "kind.x-k8s.io/v1alpha4"

    node {
      role = "control-plane"
    }
    node {
      role = "worker"
    }
  }
}

# 2. Configure the Kubernetes provider to use the new Kind cluster
provider "kubernetes" {
  host                   = kind_cluster.sandbox.endpoint
  client_certificate     = kind_cluster.sandbox.client_certificate
  client_key             = kind_cluster.sandbox.client_key
  cluster_ca_certificate = kind_cluster.sandbox.cluster_ca_certificate
}
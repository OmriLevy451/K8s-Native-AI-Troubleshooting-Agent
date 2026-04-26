# AI-Driven Kubernetes SRE Agent

An automated, event-driven Site Reliability Engineering (SRE) agent that leverages Large Language Models (LLMs) to diagnose and remediate Kubernetes infrastructure anomalies. 

This service acts as a high-stakes remediation pipeline. It listens to system errors via Apache Kafka, retrieves the current context of the Kubernetes cluster, and utilizes a local Ollama instance (Llama 3) via LangChain to generate precise, executable `kubectl` commands and diagnostic justifications.

## 🚀 Features

* **Event-Driven Architecture:** Consumes real-time infrastructure error events from an Apache Kafka `system-errors` topic.
* **Context-Aware Remediation:** Dynamically queries the Kubernetes API to gather live cluster state (e.g., failing pods) before generating a response.
* **AI-Powered Diagnostics:** Uses Llama 3 to analyze errors and output the single most effective `kubectl` command based on a strict SRE heuristic priority tree.
* **Secure RBAC Integration:** Operates securely within the cluster using least-privilege ServiceAccounts and ClusterRoles.

### 🆕 Recent Upgrades

This project has recently been overhauled to support enterprise-grade deployment and testing standards:

* **Terraform Provisioning:** Infrastructure as Code (IaC) has been introduced. You can now reliably provision the underlying infrastructure, namespaces, and prerequisite resources across environments using Terraform.
* **CI/CD Pipeline (GitHub Actions):** Automated workflows have been added to lint code, build the Docker image (`ai-agent:v2`), run the test suite, and push updates upon merges to the main branch.
* **Comprehensive Testing Suite:** Added unit and integration tests to ensure the LangChain prompt logic, Kafka consumer configurations, and K8s API queries function reliably before deployment.
* **Mock Servers for Local Dev:** Local development no longer requires a live Kafka cluster or Kubernetes environment. Mock servers have been integrated to simulate Kafka event streams and K8s API responses, speeding up the development cycle.

## 🏗️ Architecture

1. **Event Source:** An external system or monitor publishes JSON-formatted error messages to the Kafka broker.
2. **AI Agent:** A Python application (`agent.py`) running in a Kubernetes Deployment consumes the messages.
3. **Context Gathering:** The agent authenticates with the Kubernetes API using its in-cluster ServiceAccount to fetch the current state of cluster resources.
4. **Inference:** The error data and cluster context are passed to a locally hosted LLM (Ollama) via LangChain.
5. **Output:** The agent logs the exact `kubectl` command and a technical rationale for the automated remediation system to execute.

## 🛠️ Prerequisites

* **Kubernetes Cluster** (Minikube, kind, or managed K8s)
* **kubectl** configured to interact with your cluster
* **Docker**
* **Terraform** (v1.0+)
* **Ollama** running locally or in-cluster (configured to serve `llama3`)

## ⚙️ Setup and Installation

### 1. Infrastructure Provisioning (Terraform)
Initialize and apply the Terraform configuration to set up the foundational environment:
```bash
terraform init
terraform plan
terraform apply


2. Deploy Kafka
Deploy the Kafka broker and service to your cluster:
    kubectl apply -f manifests/kafka-deployment.yaml


3. Build and Deploy the Agent
    docker build -t ai-agent:v2 .
# If using Minikube, load the image directly:
# Kind load docker-image ai-agent:v2
    kubectl apply -f manifests/agent-deployment.yaml

4. Configure Ollama
Ensure Ollama is accessible to the agent. By default, the agent expects Ollama at:

    http://host.minikube.internal:11434


Testing and Local Development

    pip install -r requirements.txt
    pytest tests/


    🔄 CI/CD Pipeline
This repository uses GitHub Actions for Continuous Integration and Continuous Deployment. The pipeline triggers on pushes and pull requests to the main branch, performing the following steps:

Code Quality: Runs flake8 and black for Python linting and formatting.

Testing: Executes the pytest suite against the mock servers.

Build: Builds the ai-agent:v2 Docker image.


📄 License
This project is licensed under the MIT License.
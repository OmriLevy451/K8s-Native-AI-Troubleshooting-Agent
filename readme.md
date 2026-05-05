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

1. **Event Source — Event Watcher (Go):** A Go controller (`watcher/`) watches the Kubernetes Events API for `Warning` events (FailedScheduling, BackOff, OOMKilled, ErrImagePull, etc.), dedupes them per `(involvedObject.UID, reason)` over a TTL window, and publishes JSON to the Kafka `system-errors` topic.
2. **AI Agent:** A Python application (`agent.py`) running in a Kubernetes Deployment consumes the messages from `system-errors`.
3. **Context Gathering:** The agent authenticates with the Kubernetes API using its in-cluster ServiceAccount to fetch the current state of cluster resources.
4. **Inference:** The error data and cluster context are passed to a locally hosted LLM (Ollama) via LangChain.
5. **Output:** The agent logs the exact `kubectl` command and a technical rationale for the automated remediation system to execute.

## 🛠️ Prerequisites

* **kind** cluster (the project provisions one via Terraform — see `terraform/`)
* **kubectl** configured to interact with your kind cluster
* **Docker**
* **Go** (1.22+) — to build the event watcher
* **Terraform** (v1.0+)
* **Ollama** running on the host (default: `http://host.docker.internal:11434`) and serving `llama3`

## ⚙️ Setup and Installation

The order below matters: ConfigMap → Kafka → topic-creation Job → images → workloads. Skipping the wait steps will cause the topic-creation Job or the watcher/agent to crash-loop until Kafka is reachable.

### 1. Provision the kind cluster (Terraform)
```bash
cd terraform
terraform init
terraform apply
cd ..
```

### 2. Apply the Kafka ConfigMap
Shared by every producer, consumer, and the agent.
```bash
kubectl apply -f manifests/kafka-config.yaml
```

### 3. Deploy Kafka and wait for it
```bash
kubectl apply -f manifests/kafka-deployment.yaml
kubectl wait --for=condition=ready pod -l app=kafka --timeout=120s
```

### 4. Create Kafka topics
Runs as a Job; creates `system-errors` plus the noise topics documented in `TOPICS.txt`.
```bash
kubectl apply -f manifests/kafka-setup-job.yaml
kubectl wait --for=condition=complete job/kafka-setup --timeout=120s
```

### 5. Build the agent and watcher images
```bash
# AI agent (Python)
docker build -t ai-agent:v2 .

# Event watcher (Go) — first time only:
(cd watcher && go mod tidy)
docker build -t event-watcher:v1 watcher/

# Load both into the kind cluster so imagePullPolicy: IfNotPresent works
kind load docker-image ai-agent:v2 event-watcher:v1
```

### 6. Deploy the agent and watcher
```bash
kubectl apply -f manifests/agent-deployment.yaml
kubectl apply -f manifests/watcher-deployment.yaml
```

### 7. (Optional) Generate background traffic
```bash
kubectl apply -f manifests/traffic-producer.yaml
```

### 8. Configure Ollama
The agent expects Ollama at the value of `OLLAMA_HOST` in `manifests/agent-deployment.yaml`. On kind the typical value is:

    http://host.docker.internal:11434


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
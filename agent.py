import os
import json
from kafka import KafkaConsumer
from kubernetes import client, config
#from langchain_community.llms import Ollama
from langchain_ollama import OllamaLLM
from langchain_core.prompts import PromptTemplate
from kubernetes.config.config_exception import ConfigException

try:
    config.load_incluster_config()
    print("Loaded in-cluster config.")
except ConfigException:
    # for testing - Fall back to local kubeconfig
    config.load_kube_config()
    print("Loaded local kubeconfig.")

v1 = client.CoreV1Api()


ollama_base_url = os.getenv("OLLAMA_HOST", "http://host.minikube.internal:11434")
#llm = Ollama(model="llama3", base_url=ollama_base_url)

llm = OllamaLLM(model="llama3", base_url=ollama_base_url)
template = """
### SYSTEM ROLE
You are a Principal Kubernetes Site Reliability Engineer (SRE). You operate within a high-stakes automated remediation pipeline. Your objective is to generate the single most effective 'kubectl' command to either diagnose or resolve a reported infrastructure anomaly.

### INPUT PARAMETERS
- Reported Error: {error_message}
- Cluster Context: {cluster_context}

### OPERATIONAL LOGIC & CONSTRAINTS
1. SYNTAX HARD-CODED ACCURACY: You must verify syntax against the official Kubernetes API. PROHIBITED: Specifying container-level flags in 'kubectl describe' or 'kubectl logs' unless using the correct '-c' syntax for logs. 
2. NAMESPACE POLICY: Default to the 'default' namespace unless the 'cluster_context' or 'error_message' explicitly provides a different namespace string.
3. HEURISTIC PRIORITY TREE:
    * Class A (Connectivity/Timeout/Liveness): Execute 'kubectl logs'.
    * Class B (Scheduling/OOMKilled/Pending/Config): Execute 'kubectl describe'.
    * Class C (Permission/RBAC): Execute 'kubectl auth can-i'.
4. FORMATTING REQUIREMENTS:
    * Return EXACTLY one line of executable code.
    * Return EXACTLY one sentence of justification.
    * No Markdown code blocks, no preamble, no conversational filler.

### STRICT EXECUTION TEMPLATE
Command: kubectl [command] [resource_type]/[resource_name] [flags]
Justification: [Single-sentence technical rationale focusing on the specific error root cause.]
"""
prompt = PromptTemplate(template=template, input_variables=["error_message", "cluster_context"])

def get_cluster_context():
    pods = v1.list_pod_for_all_namespaces(watch=False)
    failed_pods = [p.metadata.name for p in pods.items if p.status.phase != "Running"]
    return f"Failed pods: {failed_pods}" if failed_pods else "All pods are running."

def start_agent():
    kafka_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    consumer = KafkaConsumer(
        'system-errors',
        group_id='sre-ai-remediation-group', # Added Consumer Groups
        auto_offset_reset='earliest',        # If the agent crashes, start from the last uncommitted message
        enable_auto_commit=False,            # We turn this off for safety (more on this later)
        bootstrap_servers=[kafka_servers],
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    
    print(f"Listening for errors on Kafka topic 'system-errors' at {kafka_servers}...")
    for message in consumer:
        error_data = message.value
        print(f"Received Error: {error_data['message']}")
        
        context = get_cluster_context()
        formatted_prompt = prompt.format(
            error_message=error_data['message'], 
            cluster_context=context
        )
        
        response = llm.invoke(formatted_prompt)
        print(f"AI Remediation Suggestion:\n{response}\n{'-'*40}")
        consumer.commit()

if __name__ == "__main__":
    start_agent()
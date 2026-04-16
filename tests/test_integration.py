import pytest
from langchain_community.llms import Ollama
from agent import prompt

def test_llm_prompt_formatting():
    # Test if the Langchain prompt template injects variables correctly
    error_msg = "OOMKilled on payment-api"
    cluster_ctx = "Failed pods: ['payment-api-xyz']"
    
    formatted_prompt = prompt.format(
        error_message=error_msg, 
        cluster_context=cluster_ctx
    )
    
    assert error_msg in formatted_prompt
    assert cluster_ctx in formatted_prompt
    assert "Execute 'kubectl describe'" in formatted_prompt # Checking rules are intact
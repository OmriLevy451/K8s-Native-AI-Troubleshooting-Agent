import pytest
from unittest.mock import MagicMock, patch
from agent import get_cluster_context


@patch('agent.v1')
def testGetClusterContextWithFailedPods(mockV1):
    #create fake pod data to inject into logic
    mockPod = MagicMock()
    mockPod.metadata.name = "crashingDatabaesPod"
    mockPod.status.phase = "crashLoopBackOff"

    mockV1.list_pod_for_all_namespaces.return_value.items = [mockPod]

    context = get_cluster_context()


    assert "Failed pods: ['crashingDatabaesPod']" in context

@patch('agent.v1')
def testGetClusterContextAllHealty(mockV1):
    mockV1.list_pod_for_all_namespaces.return_value.items = []

    context = get_cluster_context()

    assert context == "All pods are running."
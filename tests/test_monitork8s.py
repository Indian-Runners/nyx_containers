"""The Kubernetes monitor: `k8s_status` documents (node, namespace, status) and stale cleanup.

`nyx_monitork8s` is the read-only counterpart of `nyx_monitordocker`: it lists the pods through
the Kubernetes API and publishes one document per pod. The node column is the point of the screen
— a pod on the wrong node is what an operator looks for — and the index must not keep ghosts of
pods that were deleted.
"""

import json
import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from harness import FakeES, Harness                                       # noqa: E402

SCENARIO = Harness()
monitor = SCENARIO.load("nyx_monitork8s").module


def pod(name="nyx-restapi-7c96974b6f-2ssnm", namespace="nyx", node="demo1", phase="Running",
        ready=True, restarts=0, image="snuids/nyx_rest:v3.23.7", image2=None):
    containers = [{"name": "app", "image": image}]
    container_statuses = [{"name": "app", "ready": ready, "restartCount": restarts}]
    if image2:
        containers.append({"name": "sidecar", "image": image2})
        container_statuses.append({"name": "sidecar", "ready": ready, "restartCount": 0})
    spec = {"containers": containers}
    if node:
        spec["nodeName"] = node
    return {
        "metadata": {"name": name, "namespace": namespace,
                     "creationTimestamp": "2027-01-01T20:31:54Z"},
        "spec": spec,
        "status": {"phase": phase, "startTime": "2027-01-01T20:31:54Z",
                   "containerStatuses": container_statuses},
    }


class BuildDocumentsTests(unittest.TestCase):
    def test_a_running_pod_carries_its_namespace_node_and_a_green_icon(self):
        documents = monitor.build_documents([pod()])

        self.assertEqual(len(documents), 1)
        doc_id, document = documents[0]
        self.assertEqual(doc_id, "nyx-nyx-restapi-7c96974b6f-2ssnm")
        self.assertEqual(document["name"], "nyx-restapi-7c96974b6f-2ssnm")
        self.assertEqual(document["namespace"], "nyx")
        self.assertEqual(document["node"], "demo1")
        self.assertEqual(document["status"], "Running")
        self.assertEqual(document["ready"], "1/1")
        self.assertEqual(document["restarts"], 0)
        self.assertEqual(document["image"], "snuids/nyx_rest:v3.23.7")
        self.assertEqual(document["result_icon"], "regular/check-circle>#0F9D58")

    def test_a_pending_pod_without_a_node_is_reported_unscheduled_and_red(self):
        documents = monitor.build_documents([pod(name="waiting", phase="Pending", node="",
                                                ready=False)])

        document = documents[0][1]
        self.assertEqual(document["node"], "unscheduled")
        self.assertEqual(document["status"], "Pending")
        self.assertEqual(document["result_icon"], "exclamation-circle>#DB4437")

    def test_restarts_are_summed_and_a_not_ready_container_is_red(self):
        documents = monitor.build_documents([pod(ready=False, restarts=3,
                                                image="snuids/nyx_rest:v1", image2="busybox:1.36")])

        document = documents[0][1]
        self.assertEqual(document["restarts"], 3)
        self.assertEqual(document["ready"], "0/2")
        self.assertEqual(document["image"], "snuids/nyx_rest:v1")
        self.assertEqual(document["result_icon"], "exclamation-circle>#DB4437")

    def test_succeeded_job_pods_are_not_published(self):
        """ilm-bootstrap-N / artemis-probe are recreated on every upgrade: they stay out."""
        documents = monitor.build_documents([pod(name="ilm-bootstrap-22", phase="Succeeded"),
                                             pod(name="live")])

        self.assertEqual([d[1]["name"] for d in documents], ["live"])

    def test_a_pod_without_a_name_is_ignored(self):
        self.assertEqual(monitor.build_documents([{"metadata": {}, "status": {"phase": "Running"}}]),
                         [])

    def test_the_document_id_lowercases_and_strips_spaces(self):
        documents = monitor.build_documents([pod(name="My Pod", namespace="Name Space")])
        self.assertEqual(documents[0][0], "namespace-mypod")


class LoadDataTests(unittest.TestCase):
    def setUp(self):
        self.es = FakeES()
        monitor.es = self.es
        self.saved_pods = monitor.list_pods
        monitor.list_pods = lambda: [pod()]
        self.addCleanup(setattr, monitor, "es", None)
        self.addCleanup(setattr, monitor, "list_pods", self.saved_pods)

    def test_pods_go_to_the_k8s_status_index_under_their_namespace_and_name(self):
        count = monitor.load_data()

        self.assertEqual(count, 1)
        actions = self.es.bulk_actions()
        self.assertEqual(actions[0]["index"], {"_index": "k8s_status",
                                               "_id": "nyx-nyx-restapi-7c96974b6f-2ssnm"})
        self.assertEqual(self.es.bulk_documents()[0]["node"], "demo1")

    def test_the_documents_of_deleted_pods_are_removed(self):
        self.es.search_result = {"hits": {"hits": [
            {"_id": "nyx-nyx-restapi-7c96974b6f-2ssnm"},
            {"_id": "nyx-gone-pod"},
        ]}}

        monitor.load_data()

        delete_body = self.es.bulk_calls[-1][0]
        actions = [json.loads(line) for line in delete_body.split("\r\n") if line.strip()]
        self.assertEqual(actions, [{"delete": {"_index": "k8s_status", "_id": "nyx-gone-pod"}}])

    def test_a_missing_index_on_the_first_pass_does_not_break_the_cycle(self):
        def missing(*args, **kwargs):
            raise LookupError("index_not_found_exception")

        self.es.search = missing
        self.assertEqual(monitor.load_data(), 1)

    def test_no_elasticsearch_client_publishes_nothing(self):
        monitor.es = None
        monitor.load_data()
        self.assertEqual(self.es.bulk_calls, [])

    def test_an_api_error_propagates_to_the_caller(self):
        monitor.list_pods = lambda: (_ for _ in ()).throw(RuntimeError("kube api unreachable"))
        with self.assertRaises(RuntimeError):
            monitor.load_data()


class ListPodsTests(unittest.TestCase):
    def test_the_list_is_paginated_on_the_continue_token(self):
        pages = [
            {"items": [pod(name="a")], "metadata": {"continue": "token-2"}},
            {"items": [pod(name="b")], "metadata": {}},
        ]
        calls = []

        def fake_get(path):
            calls.append(path)
            return pages.pop(0)

        saved = monitor.k8s_get
        monitor.k8s_get = fake_get
        self.addCleanup(setattr, monitor, "k8s_get", saved)

        pods = monitor.list_pods()

        self.assertEqual([p["metadata"]["name"] for p in pods], ["a", "b"])
        self.assertEqual(calls[1], "/api/v1/pods?limit=500&continue=token-2")


if __name__ == "__main__":
    unittest.main()

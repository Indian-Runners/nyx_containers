"""
NYX MONITOR KUBERNETES
====================================
Stores the current status of the Kubernetes pods in the elastic search
k8s_status collection: one document per pod (name, namespace, node, status,
image, ready containers, restarts).

The Kubernetes counterpart of nyx_monitordocker: read-only. It never consumes a
command queue and only calls GET /api/v1/pods with the pod's ServiceAccount
token (list/watch pods RBAC). Documents of pods that disappeared are deleted
from the index on the next pass, so the screen never keeps ghosts.

VERSION HISTORY
===============

* 01 Jan 2027 1.0.0 **AMA** First version
"""

import json
import logging
import os
import platform
import ssl
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta
from logging.handlers import TimedRotatingFileHandler

from amqstompclient import amqstompclient
from opensearchpy import OpenSearch as ES, RequestsHttpConnection as RC

VERSION = "1.0.0"
MODULE = "MonitorK8s-" + os.environ.get("NODE_NAME", "1")
QUEUE = []
INDEX = os.environ.get("K8S_STATUS_INDEX", "k8s_status")
K8S_API = os.environ.get("K8S_API", "https://kubernetes.default.svc")
SA_DIR = os.environ.get("K8S_SERVICEACCOUNT_DIR", "/var/run/secrets/kubernetes.io/serviceaccount")
POLL_INTERVAL = int(os.environ.get("POLL_INTERVAL", "15"))
ICON_OK = "regular/check-circle>#0F9D58"
ICON_KO = "exclamation-circle>#DB4437"

es = None
client = None
logger = logging.getLogger(__name__)


################################################################################
def _ssl_context():
    """TLS context trusting the cluster CA mounted by Kubernetes (or the system CAs)."""
    ca = os.path.join(SA_DIR, "ca.crt")
    if os.path.exists(ca):
        return ssl.create_default_context(cafile=ca)
    return ssl.create_default_context()


def _api_token():
    try:
        with open(os.path.join(SA_DIR, "token")) as handle:
            return handle.read().strip()
    except OSError:
        return ""


def k8s_get(path):
    """GET one Kubernetes API path and return the decoded JSON body."""
    url = K8S_API.rstrip("/") + path
    headers = {"Accept": "application/json"}
    token = _api_token()
    if token:
        headers["Authorization"] = "Bearer " + token
    request = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(request, timeout=15, context=_ssl_context()) as response:
        return json.loads(response.read().decode("utf-8"))


def list_pods():
    """Every pod of every namespace; paginates on `metadata.continue`."""
    pods = []
    continue_token = None
    while True:
        path = "/api/v1/pods?limit=500"
        if continue_token:
            path += "&continue=" + urllib.parse.quote(continue_token, safe="")
        data = k8s_get(path)
        pods.extend(data.get("items") or [])
        continue_token = (data.get("metadata") or {}).get("continue")
        if not continue_token:
            break
    return pods


def build_documents(pods, now=None):
    """Turn the pod list into `(doc_id, document)` pairs for the k8s_status index."""
    timestamp = (now or datetime.now()).isoformat()
    documents = []
    for pod in pods:
        metadata = pod.get("metadata") or {}
        status = pod.get("status") or {}
        spec = pod.get("spec") or {}
        phase = status.get("phase") or "Unknown"
        # Completed Job pods (ilm-bootstrap-N, artemis-probe, ...) are recreated on every
        # upgrade; keeping them would flood the screen with dead rows.
        if phase == "Succeeded":
            continue
        name = metadata.get("name") or ""
        if not name:
            continue
        namespace = metadata.get("namespace") or ""
        containers = spec.get("containers") or []
        states = status.get("containerStatuses") or []
        total = len(containers) or len(states)
        ready = sum(1 for container in states if container.get("ready"))
        restarts = sum(int(container.get("restartCount") or 0) for container in states)
        document = {
            "name": name,
            "shortname": name,
            "namespace": namespace,
            "node": spec.get("nodeName") or "unscheduled",
            "status": phase,
            "ready": "{}/{}".format(ready, total) if total else "",
            "restarts": restarts,
            "image": containers[0].get("image", "") if containers else "",
            "created": metadata.get("creationTimestamp"),
            "started": status.get("startTime"),
            "@timestamp": timestamp,
        }
        healthy = phase == "Running" and total > 0 and ready == total
        document["result_icon"] = ICON_OK if healthy else ICON_KO
        doc_id = "{}-{}".format(namespace, name).replace(" ", "").lower()
        documents.append((doc_id, document))
    return documents


def _delete_stale(current_ids):
    """Delete the documents of pods that no longer exist. Returns how many went away."""
    try:
        found = es.search(index=INDEX, body={"size": 10000, "_source": False,
                                             "query": {"match_all": {}}})
    except Exception:
        # Index does not exist yet on the very first pass.
        return 0
    hits = ((found or {}).get("hits") or {}).get("hits") or []
    existing = {hit.get("_id") for hit in hits}
    stale = sorted(existing - set(current_ids))
    if not stale:
        return 0
    body = "".join(json.dumps({"delete": {"_index": INDEX, "_id": doc_id}}) + "\r\n"
                   for doc_id in stale)
    es.bulk(body)
    return len(stale)


def load_data():
    logger.info("Load Data............................")
    if es is None:
        logger.error("Elasticsearch client not initialised")
        return 0
    pods = list_pods()
    documents = build_documents(pods)
    bulkbody = ""
    for doc_id, document in documents:
        bulkbody += json.dumps({"index": {"_index": INDEX, "_id": doc_id}}) + "\r\n"
        bulkbody += json.dumps(document) + "\r\n"
    if bulkbody:
        logger.info("BULK")
        res = es.bulk(bulkbody)
        if res.get("errors"):
            logger.error(res)
    removed = _delete_stale({doc_id for doc_id, _ in documents})
    logger.info("k8s_status: %d pods, %d stale removed", len(documents), removed)
    logger.info(">>>Load Data............................")
    return len(documents)


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(module)s - %(funcName)s: %(message)s', datefmt="%Y-%m-%d %H:%M:%S")
    logger = logging.getLogger()

    if os.environ.get("USE_LOGSTASH", "false").lower() == "true":
        from logstash_async.handler import AsynchronousLogstashHandler
        logger.info("Adding logstash appender")
        lshandler = AsynchronousLogstashHandler("logstash", 5001, database_path='logstash_test.db')
        lshandler.setLevel(logging.ERROR)
        logger.addHandler(lshandler)

    handler = TimedRotatingFileHandler("logs/" + MODULE + ".log",
                                       when="d", interval=1, backupCount=30)
    logFormatter = logging.Formatter('%(asctime)s.%(msecs)03d %(levelname)s %(module)s - %(funcName)s: %(message)s')
    handler.setFormatter(logFormatter)
    logger.addHandler(handler)

    logger.info("==============================")
    logger.info("Starting: %s" % MODULE)
    logger.info("Module:   %s" % VERSION)
    logger.info("==============================")

    # >> AMQC (life sign only: this monitor accepts no commands)
    server = {"ip": os.environ["AMQC_URL"], "port": os.environ["AMQC_PORT"],
              "login": os.environ["AMQC_LOGIN"], "password": os.environ["AMQC_PASSWORD"]}

    conn = amqstompclient.AMQClient(server,
                                    {"name": MODULE, "version": VERSION, "lifesign": "/topic/NYX_MODULE_INFO"},
                                    QUEUE, callback=None)

    # >> ELK
    logger.info(os.environ["ELK_SSL"])
    if os.environ["ELK_SSL"] == "true":
        host_params = {'host': os.environ["ELK_URL"], 'port': int(os.environ["ELK_PORT"]), 'use_ssl': True}
        es = ES([host_params], connection_class=RC, http_auth=(os.environ["ELK_LOGIN"], os.environ["ELK_PASSWORD"]), use_ssl=True, verify_certs=False)
    else:
        host_params = "http://" + os.environ["ELK_URL"] + ":" + os.environ["ELK_PORT"]
        es = ES(hosts=[host_params])

    logger.info("K8S_API           :" + K8S_API)
    logger.info("AMQC_URL          :" + os.environ["AMQC_URL"])

    lastrun = datetime.now() - timedelta(seconds=60)

    while True:
        time.sleep(5)
        logger.info("Waiting for messages.................")
        try:
            if lastrun + timedelta(seconds=POLL_INTERVAL) < datetime.now():
                logger.info("Loading pods from kubernetes API")
                load_data()
                logger.info("Done")
                lastrun = datetime.now()
        except Exception:
            logger.error("Unable monitor kubernetes.", exc_info=True)

        try:
            variables = {"platform": "_/_".join(platform.uname()), "icon": "cubes"}
            variables["queue"] = ",".join(QUEUE)
            conn.send_life_sign(variables=variables)
        except Exception:
            logger.error("Unable to send life sign.", exc_info=True)

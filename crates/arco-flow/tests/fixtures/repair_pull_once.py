#!/usr/bin/python3
"""Local test worker for the single computation-only wake-recovery fixture."""
import json
import os
import sys
from urllib.request import Request, urlopen

assert len(sys.argv) == 3 and sys.argv[1] == "pull-once"
assert "ARCO_PULL_BEARER" not in os.environ
assert "UNRELATED_SENTINEL" not in os.environ
base = os.environ["ARCO_FLOW_API_URL"] + "/worker-pull"
assert base.startswith("http://127.0.0.1:")


def post(path, token, body):
    request = Request(base + "/api/v1/tasks/" + path, json.dumps(body).encode(), {
        "authorization": "Bearer " + token, "content-type": "application/json",
    })
    with urlopen(request, timeout=4) as response:
        return json.load(response)


def pull_once(execute=None):
    reply = post("claim", os.environ["ARCO_FLOW_WORKER_PULL_SESSION_TOKEN"], {"requestId": sys.argv[2]})
    assert reply["status"] == "granted"
    env = reply["grant"]["envelope"]
    assert env["tenantId"] == os.environ["ARCO_FLOW_TENANT_ID"]
    assert env["workspaceId"] == os.environ["ARCO_FLOW_WORKSPACE_ID"]
    assert env["callbackBaseUrl"] == base and not env["requiresVisibleOutput"]
    identity = {"attempt": env["attempt"], "attemptId": env["attemptId"],
                "workerId": os.environ["ARCO_FLOW_WORKER_ID"]}
    task, token = env["taskId"] + "/", env["taskToken"]
    assert post(task + "started", token, identity)["acknowledged"]
    assert env["payload"] == {"work": "task-000"}
    if execute is not None:
        execute({name: env[name] for name in ("runId", "taskKey", "dispatchId", "attemptId", "attempt")})
    heartbeat = post(task + "heartbeat", token, identity)
    assert heartbeat["acknowledged"] and not heartbeat["shouldCancel"]
    done = post(task + "completed", token, dict(identity, outcome="SUCCEEDED"))
    assert done["acknowledged"] and done["finalState"] == "SUCCEEDED"


if __name__ == "__main__":
    pull_once()

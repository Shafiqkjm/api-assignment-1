"""Query Prefect's built-in REST API (Prefect Cloud or a local server).

Cloud:  export PREFECT_API_URL=https://api.prefect.cloud/api/accounts/<acct>/workspaces/<ws>
        export PREFECT_API_KEY=<key>
Local:  export PREFECT_API_URL=http://127.0.0.1:4200/api
"""
import json
import os

import requests

URL = os.environ.get("PREFECT_API_URL", "http://127.0.0.1:4200/api").rstrip("/")
KEY = os.environ.get("PREFECT_API_KEY")
H = {"Authorization": f"Bearer {KEY}"} if KEY else {}


def call(method, path, body=None):
    r = requests.request(method, f"{URL}{path}", headers=H, json=body, timeout=30)
    print(f"\n### {method} {path}  ->  HTTP {r.status_code}")
    return r.json() if r.content else None


if __name__ == "__main__":
    h = requests.get(f"{URL}/health", headers=H, timeout=30)
    print(f"### GET /health -> HTTP {h.status_code}: {h.text}")
    flows = call("POST", "/flows/filter", {"limit": 5})
    print([{"id": f["id"], "name": f["name"]} for f in flows])
    deps = call("POST", "/deployments/filter", {"limit": 5})
    print([{"name": d["name"], "paused": d["paused"],
            "schedule": [s["schedule"] for s in d.get("schedules", [])]} for d in deps])
    runs = call("POST", "/flow_runs/filter", {"limit": 5, "sort": "START_TIME_DESC",
                "flow_runs": {"state": {"type": {"any_": ["COMPLETED", "FAILED", "RUNNING"]}}}})
    print([{"name": r["name"], "state": r["state_type"], "start": r["start_time"]} for r in runs])
    if runs:
        logs = call("POST", "/logs/filter", {"limit": 5,
                    "logs": {"flow_run_id": {"any_": [runs[0]["id"]]}}})
        print(json.dumps([l["message"][:80] for l in logs], indent=1))
    print("\nVersion:", call("GET", "/admin/version"))

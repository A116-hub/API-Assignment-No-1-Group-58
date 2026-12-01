"""
2. API Access - 3.1 Retrieve and 3.2 Display key application details
====================================================================
Calls Prefect's built-in REST API and displays these application details:

  1. Flow                 GET  /flows/name/{flow_name}
  2. Deployment           GET  /deployments/name/{flow_name}/{deployment_name}
                          (status, schedule = every 120 s, tags, paused/active)
  3. Recent flow runs     POST /flow_runs/filter      (name, state, start time, duration)
  4. Task runs            POST /task_runs/filter      (each of the 12 tasks of the latest run)
  5. Run statistics       POST /flow_runs/count       (completed / failed / upcoming scheduled)
  6. Latest run summary   POST /artifacts/filter      (markdown artifact produced by the pipeline)

Every call prints its HTTP method, URL path and status code; all responses
are also saved to 2_api_access/api_responses.json for the report.

Where it connects:
  - Prefect Cloud (default): needs PREFECT_API_KEY, PREFECT_ACCOUNT_ID,
    PREFECT_WORKSPACE_ID in the .env file in the project root.
  - Local Prefect server: leave those empty and set PREFECT_API_URL=http://127.0.0.1:4200/api

Run:   python 2_api_access/api_details.py
"""

import json
import os
import sys

import requests
from dotenv import load_dotenv

ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
load_dotenv(os.path.join(ROOT, ".env"))

API_KEY = os.getenv("PREFECT_API_KEY", "").strip()
ACCOUNT_ID = os.getenv("PREFECT_ACCOUNT_ID", "").strip()
WORKSPACE_ID = os.getenv("PREFECT_WORKSPACE_ID", "").strip()
FLOW_NAME = os.getenv("PREFECT_FLOW_NAME", "telco-churn-dataops-pipeline")
DEPLOYMENT_NAME = os.getenv("PREFECT_DEPLOYMENT_NAME", "telco-churn-every-2-min")

if ACCOUNT_ID and WORKSPACE_ID:
    BASE = f"https://api.prefect.cloud/api/accounts/{ACCOUNT_ID}/workspaces/{WORKSPACE_ID}"
    TARGET = "Prefect Cloud"
else:
    BASE = os.getenv("PREFECT_API_URL", "http://127.0.0.1:4200/api").rstrip("/")
    TARGET = "Prefect server at " + BASE
HEADERS = {"Content-Type": "application/json"}
if API_KEY:
    HEADERS["Authorization"] = f"Bearer {API_KEY}"

responses = {}


def call(label, method, path, body=None):
    r = requests.request(method, BASE + path, headers=HEADERS, json=body, timeout=20)
    print(f"\n[{label}] {method} {path}  ->  HTTP {r.status_code} {r.reason}")
    responses[label] = {"request": {"method": method, "path": path, "body": body},
                        "status": r.status_code, "response": r.json() if r.content else None}
    r.raise_for_status()
    return r.json()


def line(title):
    print("\n" + "=" * 78 + f"\n{title}\n" + "=" * 78)


def main():
    if TARGET == "Prefect Cloud" and not API_KEY:
        sys.exit("PREFECT_API_KEY is empty - fill it in the .env file first.")
    print(f"Connecting to {TARGET}")

    line("1. FLOW DETAILS")
    flow = call("flow", "GET", f"/flows/name/{FLOW_NAME}")
    print(f"   Name: {flow['name']}\n   Flow ID: {flow['id']}\n   Created: {flow['created']}\n   Tags: {flow.get('tags')}")

    line("2. DEPLOYMENT DETAILS")
    dep = call("deployment", "GET", f"/deployments/name/{FLOW_NAME}/{DEPLOYMENT_NAME}")
    schedules = [s.get("schedule") for s in dep.get("schedules", [])]
    print(f"   Name: {dep['name']}\n   Deployment ID: {dep['id']}\n   Status: {dep.get('status')}"
          f"\n   Paused: {dep.get('paused')}\n   Tags: {dep.get('tags')}\n   Schedule: {schedules}"
          f"\n   Entrypoint: {dep.get('entrypoint')}")

    line("3. RECENT FLOW RUNS (latest 5)")
    runs = call("flow_runs", "POST", "/flow_runs/filter",
                {"flows": {"id": {"any_": [flow["id"]]}},
                 "flow_runs": {"state": {"type": {"any_": ["COMPLETED", "RUNNING", "FAILED", "CRASHED"]}}},
                 "sort": "START_TIME_DESC", "limit": 5})
    print(f"   {'Run name':<26}{'State':<12}{'Start time':<34}{'Duration (s)':>12}")
    for r in runs:
        print(f"   {r['name']:<26}{r['state_name']:<12}{str(r.get('start_time')):<34}{r.get('total_run_time', 0):>12.1f}")

    finished = [r for r in runs if r["state_name"] == "Completed"]
    if finished:
        latest = finished[0]
        line(f"4. TASK RUNS OF LATEST COMPLETED RUN '{latest['name']}'")
        tasks = call("task_runs", "POST", "/task_runs/filter",
                     {"flow_runs": {"id": {"any_": [latest["id"]]}}, "sort": "EXPECTED_START_TIME_ASC", "limit": 50})
        for t in tasks:
            print(f"   {t['name']:<48}{t['state_name']:<12}{t.get('total_run_time', 0):>6.2f} s")

    line("5. RUN STATISTICS")
    base_filter = {"flows": {"id": {"any_": [flow["id"]]}}}
    total = call("count_total", "POST", "/flow_runs/count", base_filter)
    done = call("count_completed", "POST", "/flow_runs/count",
                {**base_filter, "flow_runs": {"state": {"type": {"any_": ["COMPLETED"]}}}})
    failed = call("count_failed", "POST", "/flow_runs/count",
                  {**base_filter, "flow_runs": {"state": {"type": {"any_": ["FAILED", "CRASHED"]}}}})
    upcoming = call("count_scheduled", "POST", "/flow_runs/count",
                    {**base_filter, "flow_runs": {"state": {"type": {"any_": ["SCHEDULED"]}}}})
    print(f"   Completed: {done}   Failed/Crashed: {failed}   Scheduled (upcoming): {upcoming}   All: {total}")

    line("6. LATEST RUN SUMMARY ARTIFACT")
    arts = call("artifact", "POST", "/artifacts/filter",
                {"artifacts": {"key": {"any_": ["telco-churn-run-summary"]}}, "sort": "CREATED_DESC", "limit": 1})
    print(arts[0]["data"] if arts else "   (no artifact yet - wait for the first run to finish)")

    out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "api_responses.json")
    with open(out, "w") as f:
        json.dump(responses, f, indent=2, default=str)
    print(f"\nAll {len(responses)} API responses saved to {out}")


if __name__ == "__main__":
    try:
        main()
    except requests.HTTPError as e:
        print(f"\nAPI call failed: HTTP {e.response.status_code} - {e.response.text[:300]}")
        print("Check the .env values and that the pipeline has been served at least once.")
        sys.exit(1)
    except requests.ConnectionError:
        print(f"\nCould not connect to {BASE}. Is the Prefect server/Cloud login set up?")
        sys.exit(1)

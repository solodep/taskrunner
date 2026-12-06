import collections
import concurrent.futures
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
import uuid

from reports import ROOT, require, report_path, save_report

output_path = report_path("compose-batch")
project = "taskrunner-bench-" + uuid.uuid4().hex[:12]
env = dict(os.environ, TASKRUNNER_API_PORT="0", TASKRUNNER_DB_PORT="0")


def compose(*args):
    proc = subprocess.run(
        ["docker", "compose", "-p", project, *args],
        env=env,
        cwd=ROOT,
        text=True,
        capture_output=True,
        timeout=100,
    )
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip()
        raise RuntimeError(f"docker compose {' '.join(args)} failed ({proc.returncode}): {detail}")
    return proc.stdout.strip()


def sql(query):
    return compose(
        "exec", "-T", "db", "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
        "-U", "runner", "-d", "tasks", "-c", query,
    )


def fetch(path, payload=None):
    host, port = host_port
    url = f"http://{host}:{port}{path}"
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=payload, headers=headers, method="POST" if payload is not None else "GET")
    with urllib.request.urlopen(req, timeout=12) as resp:
        return resp.status, json.loads(resp.read())


def api_endpoint():
    addr = compose("port", "api", "8080").splitlines()[0].strip()
    host, port = addr.rsplit(":", 1)
    return host.strip("[]"), int(port)


def wait_ready():
    deadline = time.monotonic() + 15
    while True:
        try:
            if fetch("/readyz") == (200, {"status": "ready"}):
                return
        except (urllib.error.URLError, OSError):
            pass
        if time.monotonic() >= deadline:
            raise TimeoutError("api not ready")
        time.sleep(0.2)


def post(task_id):
    body = json.dumps({"id": task_id, "dataset_id": "orders-demo", "dataset_version": "v1"}).encode()
    code, task = fetch("/tasks", body)
    require(task_id == task["id"], f"POST {task_id} returned {task}")
    return code, task["status"]


task_ids = [str(uuid.uuid4()) for _ in range(1536)]
try:
    compose("up", "-d", "--no-build", "--wait", "api", "db")
    host_port = api_endpoint()
    wait_ready()
    require(sql("SELECT to_regclass('tasks_claim_fifo_idx')") == "tasks_claim_fifo_idx", "FIFO index missing")

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        first = collections.Counter(pool.map(post, task_ids))
        require(first == {(201, "queued"): len(task_ids)}, f"bad initial POST: {first}")
        compose("up", "-d", "--no-build", "--wait", "--scale", "worker=3", "worker")
        repeats = collections.Counter(pool.map(post, task_ids))
        require(all(code == 200 for code, state in repeats), f"bad repeat POST: {repeats}")

    end = time.monotonic() + 90
    while int(sql("SELECT count(*) FROM tasks WHERE status = 'completed'")) != len(task_ids):
        if time.monotonic() >= end:
            raise TimeoutError("queue did not complete")
        time.sleep(0.25)

    report = {
        "first_posts": first[201, "queued"],
        "retries": {state: n for (code, state), n in repeats.items()},
        "completed": len(task_ids),
    }
    save_report(output_path, report)
    print(json.dumps(report))
finally:
    compose("down", "-v")
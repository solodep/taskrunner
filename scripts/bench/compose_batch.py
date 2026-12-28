import collections
import concurrent.futures
import http.client
import json
import os
import subprocess
import threading
import time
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


thread_local = threading.local()


def fetch(path, payload=None):
    host, port = host_port
    for attempt in range(2):
        conn = getattr(thread_local, "conn", None)
        if conn is None or getattr(thread_local, "target", None) != host_port:
            if conn is not None:
                conn.close()
            conn = http.client.HTTPConnection(host, port, timeout=12)
            thread_local.conn = conn
            thread_local.target = host_port
        try:
            method = "POST" if payload is not None else "GET"
            headers = {"Content-Type": "application/json"} if payload is not None else {}
            conn.request(method, path, body=payload, headers=headers)
            response = conn.getresponse()
            raw = response.read()
            if response.status >= 400:
                raise RuntimeError(
                    f"{method} {path} returned HTTP {response.status}: {raw.decode('utf-8', 'replace')}"
                )
            return response.status, json.loads(raw)
        except (http.client.HTTPException, OSError):
            conn.close()
            thread_local.conn = None
            if attempt == 1:
                raise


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
        except (RuntimeError, OSError, http.client.HTTPException):
            pass
        if time.monotonic() >= deadline:
            raise TimeoutError("api not ready")
        time.sleep(0.2)


def stored_results():
    return sql(
        """SELECT t.id, t.status, t.attempt, r.accepted_attempt, r.order_count, r.total_kopecks
        FROM tasks t LEFT JOIN results r ON r.task_id=t.id ORDER BY t.id"""
    ).splitlines()


def stored_events():
    return sql("SELECT row_to_json(e)::text FROM task_events e ORDER BY event_id").splitlines()


def post(task_id):
    body = json.dumps({"id": task_id, "dataset_id": "orders-demo", "dataset_version": "v1"}).encode()
    code, task = fetch("/tasks", body)
    require(task_id == task["id"], f"POST {task_id} returned {task}")
    return code, task["status"]


task_ids = [str(uuid.uuid4()) for _ in range(1536)]
report = {}
try:
    compose("up", "-d", "--no-build", "--wait", "api", "db")
    host_port = api_endpoint()
    wait_ready()
    require(
        sql("SELECT to_regclass('tasks_claim_fifo_idx')") == "tasks_claim_fifo_idx",
        "FIFO index missing",
    )
    require(
        sql("SELECT to_regclass('tasks_exhausted_lease_idx')") == "tasks_exhausted_lease_idx",
        "Exhausted lease index missing",
    )

    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        first = collections.Counter(pool.map(post, task_ids))
        require(first == {(201, "queued"): len(task_ids)}, f"bad initial POST: {first}")
        compose("up", "-d", "--no-build", "--wait", "--scale", "worker=3", "worker")
        repeats = collections.Counter(pool.map(post, task_ids))
        require(all(code == 200 for code, state in repeats), f"bad repeat POST: {repeats}")

    end = time.monotonic() + 90
    while int(sql("SELECT count(*) FROM tasks WHERE status='completed'")) != len(task_ids):
        if time.monotonic() >= end:
            raise TimeoutError("queue did not complete")
        time.sleep(0.25)

    before_restart = stored_results()
    expected = sorted(f"{task_id}|completed|1|1|3|12500" for task_id in task_ids)
    require(before_restart == expected, "db rows mismatch")

    audit = json.loads(
        sql(
            """WITH history AS (
        SELECT task_id, count(*) FILTER (WHERE event_type='created') c,
            count(*) FILTER (WHERE event_type='claimed') g,
            count(*) FILTER (WHERE event_type='completed') f,
            count(*) FILTER (WHERE event_type='finish_rejected') x
        FROM task_events GROUP BY task_id)
        SELECT json_build_object('tasks', count(*), 'results', (SELECT count(*) FROM results),
            'workers', (SELECT count(DISTINCT worker_id) FROM task_events WHERE event_type='claimed'),
            'correct', count(*) FILTER (WHERE t.status='completed' AND t.attempt=1 AND r.accepted_attempt=1
            AND r.order_count=3 AND r.total_kopecks=12500 AND h.c=1 AND h.g=1 AND h.f=1 AND h.x=0))
        FROM tasks t LEFT JOIN results r ON r.task_id=t.id LEFT JOIN history h ON h.task_id=t.id"""
        )
    )
    require(
        audit == dict(tasks=len(task_ids), results=len(task_ids), workers=3, correct=len(task_ids)),
        f"audit mismatch: {audit}",
    )
    report.update(
        first_posts=first[201, "queued"],
        retries={state: n for (code, state), n in repeats.items()},
        identical_id_sets=True,
        audit=audit,
    )

    code, snapshot = fetch("/tasks/" + task_ids[-1])
    require(
        code == 200 and snapshot["status"] == "completed" and snapshot["attempt"] == 1,
        f"bad GET before restart: {code} {snapshot}",
    )

    dbid = compose("ps", "-q", "db")
    events_before = stored_events()
    require(len(events_before) >= 3 * len(task_ids), "incomplete task event log")
    compose("stop")
    status = subprocess.check_output(
        ["docker", "inspect", dbid, "--format", "{{.State.ExitCode}}"], text=True
    ).strip()
    require(
        status == "0" and "database system is shut down" in compose("logs", "--no-color", "--tail=15", "db"),
        f"db dirty stop (exit {status})",
    )

    compose("up", "-d", "--no-build", "--wait", "api", "db")
    host_port = api_endpoint()
    wait_ready()
    require(fetch("/tasks/" + task_ids[-1]) == (200, snapshot), "snapshot changed after restart")
    after_restart = stored_results()
    require(after_restart == before_restart, "db rows changed after restart")
    events_after = stored_events()
    require(events_after == events_before, "task events changed after restart")

    report.update(
        db_exit_code=int(status),
        events_after_restart=len(events_after),
        same_events_after_restart=True,
        results_after_restart=len(after_restart),
        same_snapshot_after_restart=True,
        all_results_match_after_restart=True,
    )
    save_report(output_path, report)
    print(json.dumps(report))
finally:
    compose("down", "-v")

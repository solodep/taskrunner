import json
import re
import statistics
import subprocess

from reports import ROOT, require, report_path, save_report

output_path = report_path("queue-plans")
source = (ROOT / "internal/queue/claim.go").read_text(encoding="utf-8")


def compact(sql):
    return " ".join(sql.split())


new_sql = compact(
    re.search(
        r"WITH candidate AS \(\s*(SELECT id, attempt \+ 1 AS next_attempt.*?FOR UPDATE SKIP LOCKED)",
        source,
        re.S,
    )[1]
)
new_filter = "status IN ('queued', 'running') AND attempt < max_attempts AND (status = 'queued' OR lease_until <= clock_timestamp())"
old_filter = "attempt < max_attempts AND (status = 'queued' OR (status = 'running' AND lease_until <= clock_timestamp()))"
require(new_filter in new_sql, "claim.go filter mismatch")
old_sql = new_sql.replace(new_filter, old_filter).replace("id, attempt + 1 AS next_attempt", "id")

migration_004 = (ROOT / "migrations/004_claim_fifo.sql").read_text(encoding="utf-8")
psql = [
    "docker", "compose", "exec", "-T", "db", "psql",
    "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "runner", "-d", "tasks",
]


def run(sql):
    proc = subprocess.run(psql, cwd=ROOT, input=sql, text=True, capture_output=True)
    if proc.returncode != 0:
        raise RuntimeError(f"psql failed ({proc.returncode}): {proc.stderr.strip() or proc.stdout.strip()}")
    return proc.stdout


def nodes(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from nodes(child)


def measure(setup_sql, query):
    sql = setup_sql + "\nANALYZE tasks;\n"
    for i in range(16):
        sql += (
            f"\\echo sample={i}\nSAVEPOINT sample;\n"
            f"EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) {query};\n"
            "ROLLBACK TO sample;\nRELEASE sample;\n"
        )
    output = run(sql + "ROLLBACK;")
    plans = [json.loads(block)[0] for block in re.split(r"sample=\d+\s*", output)[1:]]
    require(len(plans) == 16, f"want 16 plans, got {len(plans)}")
    plans = plans[1:]
    tree = list(nodes(plans[-1]["Plan"]))
    return dict(
        executions=len(plans),
        median_ms=statistics.median(p["Execution Time"] for p in plans),
        input_rows_to_sort=[n["Plans"][0]["Actual Rows"] for n in tree if n["Node Type"] == "Sort"],
        candidate_indexes=[n["Index Name"] for n in tree if "Index Name" in n and "pkey" not in n["Index Name"]],
        index_conditions=[n["Index Cond"] for n in tree if "Index Cond" in n],
        rows_removed_by_filter=sum(n.get("Rows Removed by Filter", 0) * n["Actual Loops"] for n in tree),
        median_local_blocks=statistics.median(
            p["Plan"]["Local Hit Blocks"] + p["Plan"]["Local Read Blocks"] for p in plans
        ),
    )


base_temp_table = """
BEGIN;
CREATE TEMP TABLE tasks (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset text NOT NULL DEFAULT 'orders-v1' CHECK (dataset = 'orders-v1'),
    status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'running', 'completed', 'failed')),
    attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    worker_id text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_until timestamptz,
    max_attempts integer NOT NULL DEFAULT 3,
    CHECK ((status = 'running') = (worker_id IS NOT NULL)),
    CHECK ((status = 'queued') = (attempt = 0)),
    CHECK ((status = 'running') = (lease_until IS NOT NULL)),
    CHECK (max_attempts > 0 AND attempt <= max_attempts)
);
CREATE INDEX tasks_queue_idx ON tasks (created_at, id) WHERE status = 'queued';
CREATE INDEX tasks_lease_idx ON tasks (lease_until, id) WHERE status = 'running';
"""

setup = base_temp_table + """
INSERT INTO tasks (status, attempt) SELECT 'completed', 1 FROM generate_series(1, 100000);
INSERT INTO tasks (status, attempt, worker_id, lease_until)
SELECT 'running', 1, 'worker' || n, clock_timestamp() + interval '1 hour' FROM generate_series(1, 3) n;
"""

report = dict(
    database=run("SHOW server_version;").strip(),
    historical_rows=100000,
    live_leases=3,
    measured="FIFO and expiry SELECT FOR UPDATE SKIP LOCKED measured separately on temporary tables, warm cache, 1 warmup then 15 samples",
    samples=[],
)

for depth in (0, 20000):
    for version, query in (("003", old_sql), ("004", new_sql)):
        sql = setup
        if depth:
            sql += f"INSERT INTO tasks (id) SELECT gen_random_uuid() FROM generate_series(1, {depth});\n"
        if version == "004":
            sql += migration_004 + "\n"
        report["samples"].append(dict(schema=version, queued=depth, **measure(sql, query)))

# Отдельно замеряем поиск просроченных финальных попыток на том же прогретом кеше.
expiry_query = compact(
    re.search(
        r"WITH exhausted AS \(\s*(SELECT id, worker_id FROM tasks.*?FOR UPDATE SKIP LOCKED)",
        source,
        re.S,
    )[1]
)
cutoff = "lease_until <= statement_timestamp()"
require(cutoff in expiry_query, "claim.go expiry cutoff mismatch")

report["expiry_scan"] = []
for live in (3, 20000):
    sql = base_temp_table + f"""
    INSERT INTO tasks (status, attempt, worker_id, lease_until)
    SELECT 'running', CASE WHEN n % 4 = 1 THEN 3 ELSE 1 END, 'busy', statement_timestamp() + interval '1 hour'
    FROM generate_series(1, {live}) n;
    """
    for clock in ("clock_timestamp()", "statement_timestamp()"):
        query = expiry_query.replace(cutoff, "lease_until <= " + clock)
        report["expiry_scan"].append(dict(live_leases=live, expired=0, cutoff=clock, **measure(sql, query)))

# Сравниваем схему 004 (tasks_lease_idx) и 005 (tasks_exhausted_lease_idx) на 10 000 просроченных нефинальных попыток.
report["expired_non_final_scan"] = []
for schema, extra_index in (
    ("004", ""),
    (
        "005",
        "CREATE INDEX tasks_exhausted_lease_idx ON tasks (lease_until, id) WHERE status = 'running' AND attempt = max_attempts;\n",
    ),
):
    sql = base_temp_table + extra_index + """
    INSERT INTO tasks (status, attempt, max_attempts, worker_id, lease_until)
    SELECT 'running', 1, 3, 'busy', statement_timestamp() - interval '10 seconds'
    FROM generate_series(1, 10000) n;
    """
    report["expired_non_final_scan"].append(
        dict(schema=schema, expired_non_final=10000, expired_final=0, **measure(sql, expiry_query))
    )

save_report(output_path, report)
print(json.dumps(report))

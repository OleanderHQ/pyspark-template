---
name: oleander-spark-submit
description: >-
  Submits, monitors, aborts, and configures Spark jobs on oleander via MCP
  (spark_jobs_submit), the CLI, and the TypeScript SDK. Use when uploading
  artifacts, running PySpark jobs, polling run state, or automating Spark
  workflows.
---

# oleander Spark Submit

Use this skill when submitting Spark jobs to oleander, monitoring run state, or building automated workflows that execute Spark jobs.

## MCP submission

Use these tools when working through the oleander MCP server (Claude Code,
Cursor, etc.). Tool names are underscore-delimited — for example
`spark_jobs_submit`, not `spark.jobs.submit` or `oleander_submit_spark_job`.

For **SQL** that writes to a table, use `query_submit`, which routes the
query and sizes compute automatically. Use `spark_sql_submit` only when the
run needs a durable job name or explicit machine types. See the `lake-query`
skill.

### Artifacts

Before submitting a PySpark script, check whether it is already uploaded:

1. `spark_artifacts_list` — list ready artifacts and versions
2. If missing or the user asks for a new version: `spark_artifacts_upload`
   with `entrypoint`, `entrypoint_content_base64`, and `confirm: true`
3. To inspect source before running: `spark_artifacts_get`

Pass the artifact **basename** from the list (for example `my_job.py`) as
`properties.entrypoint` in `spark_jobs_submit`, not the storage URI.

### Submit a job

Call `spark_jobs_submit` with:

- `namespace` and `name` — job identity
- `properties.entrypoint` — artifact basename
- `properties.entrypointArguments` — optional args passed to the script
- `properties.driverMachineType`, `properties.executorMachineType`,
  `properties.executorNumbers` — sizing (defaults: `spark.1.b`, 2 executors)
- `confirm: true`

The response includes `runId` and initial `state` (typically `SUBMITTED`).
The job runs on oleander-managed Spark, or on the organization's own Kubernetes
cluster when it has one turned on.

### Monitor a run

Poll until the run reaches a terminal state (`COMPLETE`, `FAIL`, or `ABORT`):

1. `jobs_runs_get` with the `run_id` from submit
2. Retry if the run is not visible yet — freshly submitted runs can take a
   moment to appear

Related tools after submit:

- `jobs_runs_list` — recent runs for a `namespace` + job name
- `jobs_logs_get` — driver and executor logs
- `jobs_traces_get` — OpenTelemetry traces
- `jobs_cost_get` — run cost breakdown
- `jobs_lineage_get` — datasets read and written

Cost and lineage are available once a run completes. Fetch them when the user
asks for them.

### Abort a run

Call `spark_jobs_abort` with `run_id` and `confirm: true` to stop an active
run. Check state with `jobs_runs_get` first if unsure whether it is still
running.

## CLI submission

Upload a script, then submit it from the terminal:

```bash
oleander spark jobs upload my_job.py

oleander spark jobs submit my_job.py \
  --namespace my_namespace \
  --name my-job-name
```

To pass arguments to the script, repeat `--args` once for each one, in order:

```bash
oleander spark jobs submit my_job.py \
  --namespace my_namespace \
  --name my-job-name \
  --args=--input-table=oleander.default.sf_311 \
  --args=--output-catalog=oleander.results
```

The CLI waits for the run to reach a terminal state (`COMPLETE`, `FAIL`, or
`ABORT`) and exits 1 if it fails, is aborted, or outlives `--timeout` (default
`1h`). Pass `--no-wait` to return right after submit, and `--json` for
machine-readable output.

Follow up on a run from the CLI:

```bash
oleander runs inspect <run-id> --wait --logs  # wait and show recent logs
oleander runs logs <run-id> --level error     # log lines only
oleander runs cancel <run-id>                 # stop an active run
```

With explicit driver and executor sizing:

```bash
oleander spark jobs submit my_job.py \
  --namespace my_namespace \
  --name my-job-name \
  --driver-machine-type spark.8.c \
  --executor-machine-type spark.8.c \
  --executor-numbers 4
```

## Python dependencies

Upload the job's own modules and its third-party packages with the script:

```bash
oleander spark jobs upload my_job.py \
  --py-files out/pyfiles.zip \
  --virtualenv out/environment.tar.gz
```

- `--py-files` takes a `.zip` or `.egg` of Python modules.
- `--virtualenv` takes a `.tar.gz` made with `venv-pack`. Build it with Python
  3.12 on Debian bookworm (the `python:3.12-slim-bookworm` image), for the
  CPU the job runs on: arm64 on oleander-managed Spark.
- Both default to those `out/` paths when the files exist, so check for stale
  builds there before uploading.

A job whose archive was built for another Python version fails at startup with
`error=2, No such file or directory`. Rebuild the archive and upload it again.

In a project from `oleander spark init`, `make` builds both files. For a
Kubernetes cluster with amd64 nodes, run
`make rebuild DOCKER_PLATFORM=linux/amd64`.

## TypeScript SDK submission

Use `@oleanderhq/sdk` to submit jobs programmatically:

```typescript
import { Oleander, RunNotFoundError } from "@oleanderhq/sdk";

const oleander = new Oleander(); // reads OLEANDER_API_KEY from env

const { runId } = await oleander.submitSparkJob({
  cluster: "oleander",
  namespace: "my_namespace",
  name: "my-job-name",
  entrypoint: "my_job.py",
});
```

Submit and wait for completion with built-in polling:

```typescript
const result = await oleander.submitSparkJobAndWait({
  cluster: "oleander",
  namespace: "my_namespace",
  name: "my-job-name",
  entrypoint: "my_job.py",
});
```

## Polling for run state

When not using `submitSparkJobAndWait`, poll manually with `getRun`:

```typescript
import { Oleander, RunNotFoundError } from "@oleanderhq/sdk";

const oleander = new Oleander();
const { runId } = await oleander.submitSparkJob({ ... });

const started = Date.now();
const timeoutMs = 900_000; // 15 minutes
let notFoundRetries = 10;

while (Date.now() - started < timeoutMs) {
  await wait.for({ seconds: 60 });
  try {
    const run = await oleander.getRun(runId);
    const state = run.state ?? "";
    if (state === "COMPLETE" || state === "FAIL" || state === "ABORT") {
      return { runId, state, run };
    }
  } catch (error) {
    if (error instanceof RunNotFoundError) {
      notFoundRetries--;
      if (notFoundRetries <= 0) throw error;
      continue; // run may not be visible yet; retry
    }
    throw error;
  }
}

throw new Error(`Timeout waiting for run ${runId}`);
```

Always handle `RunNotFoundError` — a freshly submitted run may not be immediately visible.

## Machine types

Machine types follow the pattern `spark.<size>.<class>`. Default: `spark.1.b` for both driver and executors.

**Compute (`c`)** — 2:1 RAM:vCPU, CPU-bound transformations:

| Type       | vCPU | RAM   |
| ---------- | ---- | ----- |
| spark.1.c  |    1 |  2 GB |
| spark.2.c  |    2 |  4 GB |
| spark.4.c  |    4 |  8 GB |
| spark.8.c  |    8 | 16 GB |
| spark.16.c |   16 | 32 GB |

**Balanced (`b`)** — 4:1 RAM:vCPU, general purpose:

| Type       | vCPU | RAM   |
| ---------- | ---- | ----- |
| spark.1.b  |    1 |  4 GB |
| spark.2.b  |    2 |  8 GB |
| spark.4.b  |    4 | 16 GB |
| spark.8.b  |    8 | 32 GB |
| spark.16.b |   16 | 64 GB |

**Memory (`m`)** — 8:1 RAM:vCPU, joins/aggregations that spill:

| Type       | vCPU | RAM    |
| ---------- | ---- | ------ |
| spark.1.m  |    1 |   8 GB |
| spark.2.m  |    2 |  16 GB |
| spark.4.m  |    4 |  30 GB |
| spark.8.m  |    8 |  60 GB |
| spark.16.m |   16 | 120 GB |

## Executor count

- Default: 2 executors
- Minimum: 1
- Scale up for large data volumes; keep low for small or exploratory jobs

## Testing results after a job run

### Ad-hoc SQL query

Run a single SQL query against the lake and print results as a table:

```bash
oleander query "SELECT * FROM oleander.my_namespace.my_table LIMIT 20"
```

Write results to a table:

```bash
oleander query submit "SELECT id, sum(value) AS total FROM oleander.my_namespace.my_table GROUP BY 1" \
  --destination my_namespace.my_totals
```

### Interactive DuckDB terminal

Launch a full DuckDB REPL with all registered catalogs pre-attached:

```bash
oleander duckdb
```

## Script structure conventions

- Accept table names and output destinations as `argparse` arguments, not hardcoded.
- Validate required env vars at startup and fail fast with a clear error message.
- Return a non-zero exit code on failure (`sys.exit(2)`), not just a log message.
- Print a structured JSON summary at the end for observability.

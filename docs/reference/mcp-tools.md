---
description: Complete reference for the 15 tools exposed by the srunx MCP server — submit_job, run_workflow, get_job_status, inspect_mount, sync_files, and more.
---

# MCP Tool Reference

Complete reference for all 15 tools exposed by the srunx MCP server.

The server is started with `uvx --from 'srunx[mcp]' srunx-mcp` (or the
plain `srunx-mcp` binary after `uv tool install --with 'mcp[cli]' srunx`)
and communicates over stdio using the Model Context Protocol. See
[MCP Setup](../tutorials/mcp-setup.md) for registration details.

All tools return a JSON object with a `success` boolean. On success,
additional fields carry the result data. On failure, an `error` string
describes what went wrong.

Every tool that talks to SLURM takes an explicit `cluster` argument (a name
from `list_clusters`). MCP never falls back to `$SRUNX_CLUSTER`, a project's
`cluster`, or `default_cluster`; calling such a tool without `cluster` returns
an error. Tools that use project mounts or project defaults take `project`:
the project root directory holding `.srunx/config.toml`.

## Job Management

### submit_job

Submit a SLURM job.

**Parameters:**

| Name | Type | Required | Default | Description |
|----|----|----|----|----|
| `command` | str | Yes |  | Shell command to execute (e.g. `"python train.py --epochs 100"`) |
| `name` | str | No | `"job"` | Job name for identification in the SLURM queue |
| `nodes` | int \| null | No | `null` | Number of compute nodes to allocate |
| `gpus_per_node` | int \| null | No | `null` | Number of GPUs per node (0 for CPU-only) |
| `ntasks_per_node` | int \| null | No | `null` | Number of tasks per node |
| `cpus_per_task` | int \| null | No | `null` | Number of CPUs per task |
| `memory_per_node` | str \| null | No | `null` | Memory per node (e.g. `"32GB"`, `"64G"`) |
| `time_limit` | str \| null | No | `null` | Wall time limit (e.g. `"4:00:00"`, `"1-00:00:00"`) |
| `partition` | str \| null | No | `null` | SLURM partition name (e.g. `"gpu"`, `"cpu"`) |
| `nodelist` | str \| null | No | `null` | Specific nodes to use (e.g. `"node001,node002"`) |
| `conda` | str \| null | No | `null` | Conda environment name to activate before running |
| `venv` | str \| null | No | `null` | Path to Python virtual environment to activate |
| `env_vars` | dict \| null | No | `null` | Additional environment variables as key-value pairs |
| `log_dir` | str \| null | No | `null` | Directory for stdout/stderr log files |
| `work_dir` | str \| null | No | `null` | Working directory for the job (defaults to cwd; required on an SSH cluster) |
| `cluster` | str | Yes |  | Cluster name (see `list_clusters`). Required — MCP never picks a cluster implicitly |
| `project` | str \| null | No | `null` | Project root whose `.srunx/config.toml` defaults apply |

Omitted resource / environment arguments come from the cluster's configured
defaults (user config, plus the project's when `project` is given), not from
fixed values.

**Return value:**

``` json
{
  "success": true,
  "job_id": "12345",
  "name": "training",
  "status": "PENDING"
}
```

**Example:**

``` text
> Submit "python train.py" with 2 GPUs, conda env ml_env, 8 hour time limit
```

### list_jobs

List SLURM jobs in the queue (all users, like `squeue`).

**Parameters:**

| Name        | Type        | Required | Default | Description                                                                       |
|-------------|-------------|----------|---------|-----------------------------------------------------------------------------------|
| `cluster` | str | Yes |  | Cluster name (see `list_clusters`). Required — MCP never picks a cluster implicitly |

**Return value:**

``` json
{
  "success": true,
  "jobs": [
    {
      "name": "training",
      "job_id": "12345",
      "status": "RUNNING",
      "partition": "gpu",
      "nodes": "1"
    }
  ],
  "count": 1
}
```

### get_job_status

Get the status of a specific SLURM job.

**Parameters:**

| Name | Type | Required | Default | Description |
|----|----|----|----|----|
| `job_id` | str | Yes |  | SLURM job ID to check (numeric, e.g. `"12345"` or `"12345_1"`) |
| `cluster` | str | Yes |  | Cluster name (see `list_clusters`). Required — MCP never picks a cluster implicitly |

**Return value:**

``` json
{
  "success": true,
  "job_id": "12345",
  "name": "training",
  "status": "RUNNING",
  "partition": "gpu",
  "nodes": "1"
}
```

### cancel_job

Cancel a running or pending SLURM job. Runs `scancel -v` (the same call as
`srunx scancel`) and succeeds only when scancel confirmed the cancel.

**Parameters:**

| Name        | Type        | Required | Default | Description                                                                  |
|-------------|-------------|----------|---------|------------------------------------------------------------------------------|
| `job_id`    | str         | Yes      |         | SLURM job ID to cancel: `123`, array task `123_4` or range `123_[1-3]`       |
| `cluster` | str | Yes |  | Cluster name (see `list_clusters`). Required — MCP never picks a cluster implicitly |

**Return value:**

``` json
{
  "success": true,
  "job_id": "12345",
  "message": "Job cancelled"
}
```

**Error responses:**

Errors are returned with `{"success": false, "error": "...", "error_code": "..."}`:

- `usage_error` — an id scancel cannot take (job id 1..4294967293, task ids
  0..4000000, no leading zeros, `[a-b,c]` ranges only), checked before the
  cluster is contacted
- `not_found` — scancel does not know the id (`Invalid job id specified`)
- `already_terminal` — the job is already completing or completed
- `submit_failed` — scancel refused (e.g. another user's job), or
  `SLURM_CLUSTERS` names several clusters where scancel would run, so srunx
  did not run it
- `unavailable` — nothing confirmed the cancel (scancel did not finish, the
  controller was not reached, or the cluster could not be contacted); the job
  may still be running and the call can be retried

### get_job_logs

Get stdout/stderr logs for a SLURM job, bounded, with the real log paths.

**Parameters:**

| Name | Type | Required | Default | Description |
|----|----|----|----|----|
| `job_id` | str | Yes |  | SLURM job ID, or an array task ID such as `12345_4` |
| `job_name` | str \| null | No | `null` | Job name, also used by the file-name search |
| `cluster` | str | Yes |  | Cluster name (see `list_clusters`). Required — MCP never picks a cluster implicitly |
| `stream` | str | No | `"both"` | `stdout`, `stderr` or `both` |
| `tail_lines` | int \| null | No | `200` | Lines to return from the end of each stream when the offsets of the streams read are all 0; `null` reads forward from the start |
| `max_bytes` | int | No | `65536` | Byte cap per stream, applied on the cluster (at most 1048576) |
| `offset` | int | No | `0` | Byte offset for stdout; pass a previous `next_offset` to follow the log |
| `stderr_offset` | int | No | `0` | Byte offset for stderr |

The log is found the same way as `srunx tail` finds it, on local and SSH
clusters: `scontrol`, `squeue`, `sacct` (finished jobs), a file named after the
job ID under the job's `WorkDir` (depth 3), then a file-name search in an
absolute `$SLURM_LOG_DIR` and the MCP server's current directory (local) or
the home directory to depth 3 (SSH); `/tmp` is not one of these directories.
The two searches accept only regular files owned by the cluster user, under
the directory searched and without control characters in their path, and
every read of a file found this way checks that again (a file replaced in
between, for example by a symlink, is `log_unreadable`; on an SSH cluster the
check runs just before the file is opened, so a swap in that short gap, which
needs write access to the log's directory, is not caught). `%A` / `%a` / `%j` /
`%x` / `%u` in the path are expanded; for an array's own id the started task
with the lowest id is used. A pending array task (`123_4` while Slurm lists
task 4 as pending) is `log_not_found` with `task 123_4 has not started` in
`tried`, without a directory search.

**Return value:**

``` json
{
  "success": true,
  "job_id": "12345",
  "source": "scontrol",
  "stdout": {
    "path": "/home/me/logs/train_12345.out",
    "content": "Epoch 1/10: loss=0.45 ...",
    "next_offset": 2048,
    "truncated": false,
    "empty": false
  },
  "stderr": {
    "path": "/home/me/logs/train_12345.out",
    "content": "",
    "next_offset": 0,
    "truncated": false,
    "empty": false,
    "same_as_stdout": true
  }
}
```

`source` says where the path came from (`scontrol`, `squeue`, `sacct`,
`workdir`, `pattern`). `truncated` means more data exists (forward read) or
older data was left out (tail read). An empty log file is a success with
`empty: true`. When a log is shorter than the `offset` passed (a requeued job
rewrote it), or became shorter while it was read (tail reads too), it is read
again (a tail read returns the new log's last lines) and the stream has
`restarted: true`. A rewrite is noticed only by the smaller size: a log
rewritten and grown past `offset` again between two calls is not (as with
`tail -f`).

When the offsets of the streams read are all 0 (`offset` and `stderr_offset`
for `stream: "both"`, only the one asked for otherwise) a new read starts: the
last `tail_lines` lines of each stream, or with `tail_lines: null` each log from
its start. With `stream: "both"`, a stream at offset 0 while the other offset is
above 0 is read from its start. To read a log from its start or keep following
it, pass `tail_lines: null` on every call whose offsets are all 0, in particular
after answers with `next_offset` 0 (`restarted: true` or `empty: true`); with the
default 200 the lines written in between can be skipped.

**Errors:** `log_not_found` (with `tried`, the sources consulted),
`log_unreadable` (with `path`, e.g. the job is still pending), `usage_error`
(a bad argument), and `unavailable` when the cluster cannot be reached or does
not answer in time. An unreachable cluster is never reported as
`log_not_found`.

## Resources

### get_resources

Get current GPU and node resource availability on the SLURM cluster.

**Parameters:**

| Name | Type | Required | Default | Description |
|----|----|----|----|----|
| `partition` | str \| null | No | `null` | Specific partition to check (null for all partitions) |
| `cluster` | str | Yes |  | Cluster name (see `list_clusters`). Required — MCP never picks a cluster implicitly |

**Return value (local):**

``` json
{
  "success": true,
  "partition": "gpu",
  "total_gpus": 32,
  "gpus_in_use": 24,
  "gpus_available": 8,
  "gpu_utilization": 0.75,
  "jobs_running": 12,
  "nodes_total": 8,
  "nodes_idle": 2,
  "nodes_down": 0
}
```

**Return value (SSH):**

When `cluster` is an SSH cluster, the return carries a `resources`
list — one aggregated metrics object per partition (the same fields as the
local return, plus `timestamp` / `has_available_gpus`). With an explicit
`partition` the list has a single element; with `partition` omitted it has
one element per partition:

``` json
{
  "success": true,
  "partition": "gpu",
  "resources": [
    {
      "timestamp": "2026-06-23T00:00:00+00:00",
      "partition": "gpu",
      "total_gpus": 32,
      "gpus_in_use": 24,
      "gpus_available": 8,
      "jobs_running": 12,
      "nodes_total": 8,
      "nodes_idle": 2,
      "nodes_down": 0,
      "gpu_utilization": 0.75,
      "has_available_gpus": true
    }
  ]
}
```

## Workflows

### create_workflow

Create a SLURM workflow YAML file. Generates a workflow definition that can
be executed with `run_workflow`.

**Parameters:**

| Name | Type | Required | Default | Description |
|----|----|----|----|----|
| `name` | str | Yes |  | Workflow name for identification |
| `jobs` | list\[dict\] | Yes |  | List of job definitions (see schema below) |
| `output_path` | str | Yes |  | File path to write the YAML (e.g. `"workflow.yaml"`) |
| `args` | dict \| null | No | `null` | Template variables for Jinja2 templating in job definitions |
| `default_project` | str \| null | No | `null` | Default project mount name for file syncing |

**Job definition schema:**

Each entry in the `jobs` list is a dict with these fields:

| Field | Type | Required | Description |
|----|----|----|----|
| `name` | str | Yes | Job identifier (must be unique within the workflow) |
| `command` | str \| list\[str\] | Yes\* | Command to execute (\*required for regular jobs) |
| `script_path` | str | Yes\* | Path to shell script (\*required for shell jobs, mutually exclusive with `command`) |
| `depends_on` | list\[str\] | No | Job names this job depends on. Supports dependency types: `"afterok:preprocess"`, `"after:job_a"`, `"afterany:job_a"`, `"afternotok:job_a"` |
| `retry` | int | No | Number of retry attempts on failure (default 0) |
| `retry_delay` | int | No | Seconds between retries (default 60) |
| `resources` | dict | No | Resource allocation: `nodes`, `gpus_per_node`, `ntasks_per_node`, `cpus_per_task`, `memory_per_node`, `time_limit`, `partition`, `nodelist` |
| `environment` | dict | No | Environment setup: `conda`, `venv`, `env_vars`, `container` |
| `log_dir` | str | No | Log directory path |
| `work_dir` | str | No | Working directory path |

**Return value:**

``` json
{
  "success": true,
  "path": "/absolute/path/to/workflow.yaml",
  "name": "ml_pipeline",
  "job_count": 3,
  "job_names": ["preprocess", "train", "evaluate"],
  "message": "Workflow 'ml_pipeline' created at workflow.yaml"
}
```

### validate_workflow

Validate a workflow YAML file for correctness. Checks YAML syntax, job
structure, dependency resolution, and circular dependency detection.

**Parameters:**

| Name        | Type | Required | Default | Description                                |
|-------------|------|----------|---------|--------------------------------------------|
| `yaml_path` | str  | Yes      |         | Path to the YAML workflow file to validate |

**Return value:**

``` json
{
  "success": true,
  "name": "ml_pipeline",
  "valid": true,
  "job_count": 3,
  "jobs": [
    {"name": "preprocess", "depends_on": [], "command": "python preprocess.py"},
    {"name": "train", "depends_on": ["preprocess"], "command": "python train.py"},
    {"name": "evaluate", "depends_on": ["train"], "command": "python evaluate.py"}
  ]
}
```

### run_workflow

Execute a SLURM workflow from a YAML file. Jobs are executed in dependency
order -- independent jobs run in parallel, dependent jobs wait for their
prerequisites to complete.

**Parameters:**

| Name | Type | Required | Default | Description |
|----|----|----|----|----|
| `yaml_path` | str | Yes |  | Path to the YAML workflow file |
| `from_job` | str \| null | No | `null` | Start execution from this job (skip earlier jobs) |
| `to_job` | str \| null | No | `null` | Stop execution at this job (skip later jobs) |
| `single_job` | str \| null | No | `null` | Execute only this specific job, ignoring dependencies |
| `dry_run` | bool | No | `false` | Show what would be executed without running |
| `args` | dict \| null | No | `null` | Mapping merged over the YAML `args` section before Jinja rendering. `python:`-prefixed values are rejected |
| `sweep` | dict \| null | No | `null` | Sweep spec (see schema below). When present, the workflow is routed through `SweepOrchestrator` and the return shape changes |
| `cluster` | str | Yes |  | Cluster name (see `list_clusters`). Required — MCP never picks a cluster implicitly | Its configured defaults fill job fields the YAML leaves unset |
| `project` | str \| null | No | `null` | Project root (directory holding `.srunx/config.toml`); supplies project defaults and the mounts `mount` refers to |
| `mount` | str \| null | No | `null` | Project mount name used as the path-translation root for `work_dir` / `log_dir`. Requires an SSH `cluster` and `project` |

**`sweep` schema:**

| Field | Type | Required | Default | Description |
|----|----|----|----|----|
| `matrix` | dict\[str, list\[scalar\]\] | Yes |  | Axis name → list of scalar values (str, int, float, bool). Nested structures are rejected |
| `fail_fast` | bool | No | `false` | Stop launching new cells on first failure (peers already launched continue to terminal state) |
| `max_parallel` | int | No | `4` | Maximum concurrent cells. Required in YAML; MCP defaults to 4 |

**Return value (normal execution):**

``` json
{
  "success": true,
  "workflow": "ml_pipeline",
  "results": {
    "preprocess": {"job_id": "12345", "status": "COMPLETED"},
    "train": {"job_id": "12346", "status": "COMPLETED"},
    "evaluate": {"job_id": "12347", "status": "COMPLETED"}
  },
  "all_completed": true
}
```

**Return value (sweep execution):**

When `sweep` is provided, the tool blocks until every cell reaches a
terminal state and returns the aggregate counters instead of the
per-job `results` map:

``` json
{
  "success": true,
  "sweep_run_id": 42,
  "status": "completed",
  "cell_count": 9,
  "cells_completed": 8,
  "cells_failed": 1,
  "cells_cancelled": 0
}
```

**Return value (dry run):**

``` json
{
  "success": true,
  "dry_run": true,
  "workflow": "ml_pipeline",
  "jobs_to_execute": [
    {"name": "preprocess", "depends_on": [], "command": "python preprocess.py"},
    {"name": "train", "depends_on": ["preprocess"], "command": "python train.py"}
  ],
  "count": 2
}
```

!!! note
    `sweep` and `dry_run` are mutually distinct code paths: `dry_run`
    previews a non-sweep workflow, while `sweep` always executes. The
    sweep's parent `workflow_runs` rows record `submission_source="mcp"`
    (automatically stamped) and cells record `triggered_by="mcp"` after
    the V4 migration widens the `workflow_runs.triggered_by` CHECK
    allowlist.

**Error responses:**

Errors are returned with `{"success": false, "error": "..."}`:

- Mount not present for the project on that cluster →
  `"Mount '<name>' not found for the project on '<cluster>'"`
- `mount=` passed with a local cluster →
  `"mount requires an SSH cluster (there is no mount translation for local runs)"`
- A `ShellJob`'s `script_path` resolves outside every mount's `local`
  root →
  `"Script path '<path>' is outside allowed directories"`
- Any `python:` prefix in `args` or `sweep.matrix` →
  `"<source> at '<path>' contains 'python:' prefix which is not allowed: '<value>'"`
- Invalid sweep spec (non-dict matrix, bad types) →
  `"invalid sweep spec: <detail>"` or `"sweep.matrix must be a mapping"`

**Constraints:**

- MCP sweeps are **blocking** — the tool call returns only after every
  cell reaches a terminal state. This differs from the Web UI's
  `POST /api/workflows/{name}/run`, which returns `202` immediately and
  exposes progress through `GET /api/sweep_runs/{id}`.
- `max_parallel` is required in YAML and defaults to `4` when the MCP
  caller omits it.
- On an SSH cluster, a `sweep` submits every cell
  through a shared `SlurmSSHExecutorPool` (at most 32 sessions) so
  concurrent cells reuse a small set of SSH sessions against the
  cluster; a job holds a session only for each remote operation. The pool is closed when the run ends.
- MCP reads neither `$SRUNX_CLUSTER`, the project's `cluster`, nor
  `default_cluster`; the cluster is selected only by an explicit `cluster`.
- Matrix values must be scalar (`str`, `int`, `float`, `bool`); nested
  lists or dicts are rejected at load time.
- The total cell count is capped at 1000 as a safety valve.

### list_workflows

List workflow YAML files in a directory. Scans for YAML files that contain a
valid srunx workflow structure (must have `name` and `jobs` keys). Skips
hidden directories, `node_modules`, `.venv`, and `__pycache__`.

**Parameters:**

| Name        | Type | Required | Default | Description                            |
|-------------|------|----------|---------|----------------------------------------|
| `directory` | str  | No       | `"."`   | Directory to search for workflow files |

**Return value:**

``` json
{
  "success": true,
  "workflows": [
    {
      "path": "/home/user/project/workflows/ml_pipeline.yaml",
      "name": "ml_pipeline",
      "job_count": 3,
      "job_names": ["preprocess", "train", "evaluate"]
    }
  ],
  "count": 1
}
```

### get_workflow

Read and parse a workflow YAML file, returning its full structure including
resource and environment configuration for each job. Environment variables
are reported by name only (`env_var_names`), since a job without its own
inherits the configured ones; the YAML itself is in `raw_yaml`.

**Parameters:**

| Name        | Type | Required | Default | Description                    |
|-------------|------|----------|---------|--------------------------------|
| `yaml_path` | str  | Yes      |         | Path to the YAML workflow file |

**Return value:**

``` json
{
  "success": true,
  "name": "ml_pipeline",
  "args": null,
  "default_project": null,
  "jobs": [
    {
      "name": "train",
      "depends_on": ["preprocess"],
      "retry": 0,
      "retry_delay": 60,
      "command": "python train.py",
      "resources": {
        "nodes": 1,
        "gpus_per_node": 2,
        "ntasks_per_node": 1,
        "cpus_per_task": 1,
        "memory_per_node": "32GB",
        "time_limit": "8:00:00",
        "partition": null,
        "nodelist": null
      },
      "environment": {
        "conda": "ml_env",
        "venv": null,
        "env_var_names": []
      }
    }
  ],
  "raw_yaml": "name: ml_pipeline\njobs:\n  ..."
}
```

## File Sync

### inspect_mount

Report what syncing a mount would change — **without changing anything**.

Read-only: it never transfers, deletes, or creates anything on the cluster.

Its purpose is answering a question `sync_files` cannot: **what is on the
cluster that no longer exists locally?** Syncing is additive, so those files
stay — including code deleted in a local refactor, which a job can still
import and run.

**Parameters:**

| Name | Type | Required | Default | Description |
|----|----|----|----|----|
| `cluster` | str | Yes |  | SSH cluster name. No implicit fallback — it must be explicit |
| `project` | str | Yes |  | Project root (directory holding `.srunx/config.toml`) whose mounts are used |
| `mount` | str | Yes |  | Mount name from that project on that cluster |
| `max_paths` | int | No | `1000` | Cap on how many paths to list. Counts stay exact; past the cap the list is omitted, never shortened |

**Return value:**

``` json
{
  "success": true,
  "profile": "myserver",
  "mount": "ml-project",
  "local": "/home/user/projects/ml-project",
  "remote": "/home/researcher/projects/ml-project",
  "files_would_transfer": 3,
  "mirror_delete_candidates": 2,
  "mirror_delete_candidate_paths": ["old_train.py", "checkpoints/500.pt"],
  "mirror_delete_candidate_paths_omitted": false,
  "stale_uploads_known": true,
  "stale_uploads": 1,
  "stale_upload_paths": ["old_train.py"],
  "stale_upload_paths_omitted": false,
  "stale_uploads_unknown_reason": "",
  "effective_exclude_patterns": [".git/", "__pycache__/", "*.pyc"]
}
```

!!! warning "The candidates mix two very different things"
    `mirror_delete_candidate_paths` lists everything a mirror *would* remove,
    and that set contains both:

    - **produced by jobs** — checkpoints, logs, outputs. Must **not** be deleted.
    - **left over locally** — stale modules, renamed files. Usually should be.

    Treat that raw list as something to show a human, not as a delete list.

!!! tip "`stale_upload_paths` is the actionable subset"
    srunx records what it uploads, at `<mount.remote>/.srunx-manifest.json`. A
    path in that record that is no longer present locally is stale code; output
    a job wrote at a path of its own was never uploaded, so it cannot appear —
    which holds **even when the mount's excludes miss an output directory**,
    the case that otherwise buries a few stale scripts among dozens of
    artifacts.

    Two cases it cannot tell apart, both about a path that is *both* uploaded
    and job-written:

    - A job **overwrote** a file srunx uploaded (or recreated it at the same
      path). The record stores path names, not content, so what is on the
      cluster now may be the job's version rather than the one srunx sent.
    - Output **pulled** into the local tree with `srunx cluster sync --pull`
      becomes a file the next push manages, so it is recorded like any other.

    Excluding the output directories avoids both, and is worth doing anyway.
    Keep reviewing the list rather than deleting it unread — srunx reports,
    it does not act.

!!! danger "Check `stale_uploads_known` first"
    When it is `false`, `stale_uploads: 0` means **"could not tell"**, not
    "nothing is stale" — `stale_uploads_unknown_reason` says which of: nothing
    recorded yet, an unreadable or foreign-owned record, or a changed exclude
    filter. Fall back to reading the raw candidate list yourself in that case.

!!! note "Read the exclude list alongside the candidates"
    Excluded paths are invisible to this inspection *and* protected from a
    mirror's deletions, so a path absent from the candidates may simply be
    excluded rather than in sync.

The inspection takes no sync lock: it only reads, so it does not queue behind a
running sync. The trade is that its snapshot can be a moment stale.

### sync_files

Sync a configured mount from the local machine to a remote SLURM cluster
using rsync. Only mounts of the given project on that cluster can be synced —
there is no free-form path mode, so an arbitrary source cannot be pushed
to an arbitrary destination.

**Parameters:**

| Name | Type | Required | Default | Description |
|----|----|----|----|----|
| `cluster` | str | Yes |  | SSH cluster name. There is no implicit fallback — it must be explicit |
| `project` | str | Yes |  | Project root (directory holding `.srunx/config.toml`) whose mounts are used |
| `mount` | str | Yes |  | Mount name from that project on that cluster. Call `list_clusters(project=...)` to see the mounts |
| `dry_run` | bool | No | `false` | Preview only: report what would be transferred and deleted without touching the cluster |
| `delete` | bool | No | `false` | Mirror — also DELETE cluster files that no longer exist locally. Destroys remote-only data (checkpoints, job logs, outputs) |
| `max_delete` | int | No | `100` | Refuse the mirror, changing nothing, if it would delete more than this many *entries*. Must be `>= 1` |
| `approve_new_target` | bool | No | `false` | The first real sync into a remote path needs approval (the same approval as the CLI's `--yes`). Only pass `true` when the user confirmed the target |

!!! note "`max_delete` counts entries, not files"
    Entries are files **and** directories, matching rsync's own
    `--max-delete` unit. Removing a directory that holds two files counts
    as three entries — both files plus the directory — so set the cap
    above the file count you have in mind.

!!! warning
    `delete=True` removes files that exist only on the cluster, which is
    exactly what a running job produces. Preview with `dry_run=True`
    first. A real mirror is preflighted: deletions are counted in a dry
    run before anything is touched, so exceeding `max_delete` refuses
    without modifying the remote.

!!! note
    Deletion counts are exact. Path *strings* have one limit: rsync
    separates its flag block from the filename with whitespace whose
    width varies by version, so a filename that itself begins with
    spaces loses those leading spaces in `deleted_paths`. The deletion
    is still counted, so the cap and refusal logic are unaffected.

**Return value:**

``` json
{
  "success": true,
  "profile": "myserver",
  "mount": "ml-project",
  "local": "/home/user/projects/ml-project",
  "remote": "/home/researcher/projects/ml-project",
  "dry_run": false,
  "delete": false,
  "files_transferred": 12,
  "entries_deleted": 0,
  "deleted_paths": [],
  "deleted_paths_omitted": false,
  "mirror_candidates_inspected": false
}
```

`mirror_candidates_inspected` separates "nothing to delete" from "deletions were
never looked for". An additive sync does not ask rsync about them at all, so
`entries_deleted: 0` must **not** be read as "nothing is stale on the cluster" —
that is what `inspect_mount` answers.

`deleted_paths` lists every deletion. Past a very large number of
deletions the list is omitted and `deleted_paths_omitted` is `true` —
the count stays exact, and the list is never silently shortened.

## Configuration

### get_config

Get the effective job defaults for a cluster (and optionally a project). Every
value is reported with the config file it came from (`built-in` when no file
sets it). Configured `env_vars` are reported by name only (`env_var_names`),
because they may hold API keys; `srunx config show` prints their values.

**Parameters:**

| Name | Type | Required | Default | Description |
|----|----|----|----|----|
| `cluster` | str \| null | No | `null` | Cluster whose cluster-specific defaults apply. Omit to see only the global defaults |
| `project` | str \| null | No | `null` | Project root (directory holding `.srunx/config.toml`) |

**Return value:**

``` json
{
  "success": true,
  "cluster": "dgx",
  "project": "/home/user/projects/ml-project",
  "resources": {
    "nodes": 1,
    "gpus_per_node": 0,
    "ntasks_per_node": 1,
    "cpus_per_task": 1,
    "memory_per_node": null,
    "time_limit": null,
    "partition": "gpu",
    "nodelist": null
  },
  "environment": {
    "conda": null,
    "venv": null,
    "env_var_names": ["WANDB_API_KEY"]
  },
  "log_dir": "logs",
  "work_dir": null,
  "sources": {
    "resources.partition": "/home/user/.config/srunx/config.toml [clusters.dgx]"
  }
}
```

### list_clusters

List configured clusters (job targets). With `project`, each SSH cluster also
lists that project's mounts on it — the names `sync_files`, `inspect_mount`, and
`run_workflow` accept.

**Parameters:**

| Name | Type | Required | Default | Description |
|----|----|----|----|----|
| `project` | str \| null | No | `null` | Project root whose mounts to include |

**Return value:**

``` json
{
  "success": true,
  "clusters": [
    {
      "name": "dgx",
      "transport": "ssh",
      "host": "dgx-login",
      "description": "Main DGX cluster",
      "mounts": [
        {
          "name": "ml-project",
          "local": "/home/user/projects/ml-project",
          "remote": "/home/researcher/projects/ml-project"
        }
      ]
    }
  ],
  "count": 1
}
```

`mounts` is present only when `project` is given and the cluster is an SSH
cluster.

---
description: Comprehensive guide to srunx CLI commands for SLURM — sbatch / squeue / scancel / sinfo, plus clusters, layered configuration, conda/venv setup, and SSH integration.
---

# User Guide

This comprehensive guide covers all aspects of using srunx for SLURM job management.

## Core Concepts

### Jobs

A job in srunx represents a computational task that will be executed on a SLURM cluster. Jobs are defined with:

- **Command**: The command to execute
- **Resources**: CPU, memory, GPU, and time requirements
- **Environment**: Conda, virtual environment, or container setup
- **Dependencies**: Job dependencies for workflow orchestration

### Resources

srunx provides fine-grained control over resource allocation:

- `--nodes`: Number of compute nodes
- `--ntasks-per-node`: Tasks per node
- `--cpus-per-task`: CPUs per task
- `--gpus-per-node`: GPUs per node
- `--mem`: Memory per node
- `--time`: Maximum execution time

### Environment Management

srunx supports conda and virtual environment activation:

- **Conda**: `--conda env_name`
- **Virtual Environment**: `--venv /path/to/venv`

Only one of conda or venv can be specified per job.

### Container Runtimes

srunx supports multiple container runtimes for job execution. Containers are orthogonal to conda/venv — they can be used together.

**Pyxis (NVIDIA Enroot)** — default runtime, uses `srun --container-*` flags:

``` bash
srunx sbatch --wrap "python train.py" --container /path/to/image.sqsh
```

**Apptainer** — wraps the command with `apptainer exec`:

``` bash
srunx sbatch --wrap "python train.py" \
  --container "runtime=apptainer,image=/path/to/image.sif,nv=true"
```

**Singularity** — same as Apptainer with `singularity` binary:

``` bash
srunx sbatch --wrap "python train.py" \
  --container "runtime=singularity,image=/path/to/image.sif,nv=true"
```

The runtime can also be specified with a separate flag:

``` bash
srunx sbatch --wrap "python train.py" \
  --container /path/to/image.sif \
  --container-runtime apptainer
```

#### Container Options

The `--container` flag accepts a key=value format for detailed configuration:

| Key | Runtime | Description |
|----|----|----|
| `image` | All | Container image path (SIF, sqsh, or Docker URI) |
| `runtime` | All | `pyxis` (default), `apptainer`, or `singularity` |
| `mounts` / `bind` | All | Bind mounts (semicolon-separated, e.g. `/data:/data;/scratch:/scratch`) |
| `workdir` | All | Working directory inside container |
| `nv` | Apptainer | NVIDIA GPU passthrough (`true`/`false`) |
| `rocm` | Apptainer | AMD GPU passthrough (`true`/`false`) |
| `cleanenv` | Apptainer | Start with clean environment (`true`/`false`) |
| `fakeroot` | Apptainer | Run as fake root (`true`/`false`) |
| `writable_tmpfs` | Apptainer | Writable tmpfs overlay (`true`/`false`) |
| `overlay` | Apptainer | Overlay image path |
| `env` | Apptainer | Container environment variables (`KEY1=VAL1;KEY2=VAL2`) |

Example with multiple options:

``` bash
srunx sbatch --wrap "python train.py" --container \
  "runtime=apptainer,image=pytorch.sif,nv=true,bind=/data:/data;/models:/models,cleanenv=true"
```

#### Container + Conda/Venv

Containers can be combined with conda or venv. The environment activation runs on the host before the containerized command:

``` bash
srunx sbatch --wrap "python train.py" \
  --container "runtime=apptainer,image=pytorch.sif,nv=true,bind=/opt/conda:/opt/conda" \
  --conda ml_env
```

!!! note
    When using `cleanenv=true` with Apptainer, host environment variables (including those set by conda/venv activation) are stripped. Pass needed variables explicitly via `env=` or ensure the relevant paths are bind-mounted.

#### Suppressing Default Containers

If a default container is configured (via `environment.container` in a config file), you can suppress it for individual jobs:

``` bash
srunx sbatch --wrap "python train.py" --no-container
```

## Command Line Interface

### Job Submission

Basic submission:

``` bash
srunx sbatch --wrap "<command>"
```

With resource specification:

``` bash
srunx sbatch --wrap "python train.py" \
  --job-name "training_job" \
  --nodes 2 \
  --gpus-per-node 2 \
  --mem "64GB" \
  --time "8:00:00" \
  --conda ml_env
```

Flags follow real `sbatch` (`-J`, `-N`, `-c`, `-t`, `-p`, `-w`, `-D`,
`--gres=gpu:N`, `-Q` for `--quiet`, `-q` for `--qos`). Native sbatch options
that srunx does not model itself pass straight through to `sbatch` in all their
real spellings:

``` bash
srunx sbatch --array=1-10 --account=proj --qos=normal train.sh
srunx sbatch --wrap "python train.py" --dependency=afterok:123
```

For an option that is not recognized, pass one raw token with `--sbatch-arg`
(repeatable), for example `--sbatch-arg=--arr=1-10`. Options that would break
srunx's reading of the submission result (`--parsable`, `--test-only`,
`--quiet`, `--wrap`, `--help`, `--version`) are rejected with exit 2. Long-option
abbreviations are not recognized.

As with real `sbatch`, every token after the script path is passed to the
script (`$1`, `$2`, ... in the script), so put srunx and sbatch options before
the script:

``` bash
srunx sbatch --cluster gpu -p gpu train.sh config/a.yaml --prepare-only
```

Here `train.sh` receives `config/a.yaml --prepare-only`. Writing
`srunx sbatch train.sh --cluster gpu` passes `--cluster gpu` to the script
instead of choosing the cluster. Use `--` before the script when its name
starts with `-`. `--wrap` takes no script arguments.

Submit to another cluster by adding `--cluster <name>`; see
[Choosing a Cluster](#choosing-a-cluster) and
[Project Synchronization](sync.md) for auto-sync and `--snapshot`.

#### Script directives and config defaults

When you submit a script (`srunx sbatch train.sh`), srunx reads its `#SBATCH`
directives. Configured defaults (for example a partition from your config) are
forwarded to `sbatch` only for options the script does not set and you did not
type; srunx's built-in defaults are never forwarded, because Slurm has its own.

- A warning is printed when the script contradicts a cluster-specific default
  (`[clusters.<name>.defaults]`), since that default usually exists for a reason.
- Long-option abbreviations (`--part=gpu`) and bundled short options
  (`-vp gpu`) in `#SBATCH` lines are recognised like sbatch does.
- Alternative spellings of the same resource count as set: a script's
  `--mem-per-cpu` / `--mem-per-gpu` suppresses an inherited `--mem`,
  `--cpus-per-gpu` an inherited `--cpus-per-task`, and `--gres` / `--gpus` /
  `--gpus-per-task` an inherited `--gpus-per-node`.
- `--gres` is passed through verbatim; with `--wrap` it also drops an
  inherited `gpus_per_node`.
- On an SSH cluster, inherited `work_dir` / `log_dir` values that are absolute
  local paths under a mount are translated to the remote path.
- Other sbatch options can be configured as defaults in a `sbatch` table
  (see below); they follow the same rule: forwarded only when neither the
  script nor the command line sets the same option in any spelling.
- `--unset KEY` (repeatable) drops an inherited default for this submission,
  e.g. `--unset partition` or `--unset sbatch.exclude` (`--unset sbatch` drops
  every configured sbatch option).
- `--dry-run` shows the selected cluster and where each value came from.
- Slurm's `--clusters` / `-M` is rejected everywhere (flags and `#SBATCH`);
  use srunx's `--cluster` instead.
- `--yes` / `-y` approves the first sync to a new remote path without a prompt.

#### Cluster-independent paths in scripts

Paths that differ between clusters belong in the config, not in the script.

- **Your code:** every `srunx sbatch` exports `$SRUNX_CODE_DIR`, the location
  of the project's code on the target. On an SSH cluster it is the remote root
  of the mount holding the script (normally the project's `remote_dir`); on a
  local cluster it is the project root; with `--snapshot` it is the snapshot
  directory. It is not set when there is no project. srunx's value wins over a
  same-named `--env`.
- **Data and caches:** put them in per-cluster environment variables.

```toml
# ~/.config/srunx/config.toml
[clusters.gpu.defaults.environment.env_vars]
DATA_ROOT = "/lustre/proj/data"
HF_HOME = "/lustre/me/.cache/huggingface"

[clusters.hr.defaults.environment.env_vars]
DATA_ROOT = "/home/grp/proj/data"
HF_HOME = "/home/grp/me/.cache/huggingface"
```

```bash
#!/bin/bash
#SBATCH --job-name=train
python "$SRUNX_CODE_DIR/train.py" --data "$DATA_ROOT/foo"
```

The same script then runs unchanged with `--cluster gpu`, `--cluster hr` and
`--snapshot`. Values are passed as written (`~` and `$VAR` are not expanded on
your machine) and reach the job through the submission environment
(`--export=ALL`).

#### Secrets on a remote cluster

API keys can be stored once per remote account instead of being typed into
scripts. The value is read from a hidden prompt (or `--from-env VAR`) and is
never placed on a command line:

``` bash
srunx cluster secret set myserver HF_TOKEN
srunx cluster secret list myserver              # names only
srunx cluster secret unset myserver HF_TOKEN
```

Secrets live in a `0600` file at `~/.config/srunx/secrets.env` on the cluster.
srunx sources it before each submission, so jobs see the variables; a same-named
`--env KEY=VALUE` takes precedence. When the file exists, srunx adds
`--export=ALL` to `sbatch`, which overrides a script's own `#SBATCH --export=NONE`.

### Job Monitoring

Check a specific job's state (active queue):

``` bash
srunx squeue -j 12345
```

For finished jobs (srunx state DB):

``` bash
srunx history -j 12345
```

`srunx history` lists the jobs srunx submitted. Before showing them it
refreshes the jobs that are not finished. It asks each cluster with `squeue`
first, which shows what the scheduler sees now, and then with `sacct` for the
jobs `squeue` no longer lists as waiting or running (finished jobs, with their
end times). Each call covers up to 500 jobs. `sacct` reads the accounting
database, which can be some seconds behind the scheduler: asked alone, it can
still call a running job PENDING, or not know a job submitted a moment ago.
srunx saves the answer, so later runs and the Web UI show the current state.
Jobs with a notification watch are shown refreshed but saved by the Web
poller. `squeue` lists every job that has not finished, so when it no longer
lists a job that `sacct` still calls pending or running, the job has ended and
the accounting database has not recorded it yet: srunx shows that row as
`UNKNOWN` and keeps the saved status. When a cluster cannot be reached or
queried (including a failed `squeue`), or neither command reports a job, that
row also shows `UNKNOWN`. When only `sacct` fails, the jobs `squeue` lists are
still shown and the others show `UNKNOWN`. Each case prints a warning on stderr
that says why, and the saved status is left unchanged. An SSH cluster that
does not answer is given up after its SSH timeouts (see
[SSH timeouts](#ssh-timeouts)). Both commands run without any `SQUEUE_*` /
`SACCT_*` variables from your environment or login profile, since those would
change which jobs they list.

``` bash
srunx history --no-refresh      # read only srunx's database, no cluster contact
srunx history --format json     # adds state_source: history / squeue / sacct / unavailable / accounting_behind / not_found
```

The Submitted column is your local time with its UTC offset
(e.g. `2026-12-07 20:19 +09:00`). JSON output keeps the stored ISO 8601
times: UTC (`Z`) for submission times and for times `history` saved; an end
time saved by the Web poller can be the cluster's local time without an
offset.

List all jobs:

``` bash
srunx squeue
```

Filter to a single user (default is all users):

``` bash
srunx squeue --user alice
```

Live in-place refresh (like native `squeue -i`; Ctrl+C to exit):

``` bash
srunx squeue -i 5
```

Default columns are Job ID, User, Name, Status, CPUs, GPUs, Elapsed and
NodeList. Show additional columns (each `--show-*` flag adds one; `-a`
enables all):

``` bash
srunx squeue --show-partition --show-limit --show-nodes
srunx squeue -a
```

List in JSON format (always includes every field, regardless of `--show-*`):

``` bash
srunx squeue --format json
```

Inspect cluster resources:

``` bash
srunx gpus                 # GPU aggregate summary across partitions
srunx sinfo                # partition / state / nodelist (native-sinfo parity)
```

Cluster-side accounting history (real SLURM `sacct`, requires `slurmdbd`):

``` bash
srunx sacct -a -S now-1day                      # all users, last 24h
srunx sacct -j 12345 --show-steps               # include .batch / .extern sub-steps
srunx sacct -s FAILED,TIMEOUT -p gpu            # filter by state / partition
```

### Job Control

Cancel a job:

``` bash
srunx scancel 12345
```

Monitor job until completion:

``` bash
srunx sbatch --wrap "python script.py" --wait
```

## Workflows

### Workflow Definition

Workflows are defined in YAML format with jobs and dependencies:

``` yaml
name: data_pipeline

jobs:
  - name: download_data
    command: ["python", "download.py"]
    resources:
      nodes: 1
      memory_per_node: "8GB"

  - name: preprocess
    command: ["python", "preprocess.py", "--input", "data/raw"]
    depends_on: [download_data]
    resources:
      nodes: 1
      cpus_per_task: 4

  - name: train_model
    command: ["python", "train.py"]
    depends_on: [preprocess]
    resources:
      nodes: 2
      gpus_per_node: 1
      time_limit: "12:00:00"
    environment:
      conda: pytorch_env

  - name: evaluate
    command: ["python", "evaluate.py"]
    depends_on: [train_model]
```

### Workflow Execution

Run a workflow:

``` bash
srunx flow run pipeline.yaml
```

Validate workflow syntax:

``` bash
srunx flow run --validate pipeline.yaml
```

Run with custom parameters:

``` bash
srunx flow run pipeline.yaml --dry-run
```

## Advanced Features

### Callbacks and Notifications

srunx supports job completion callbacks, including Slack notifications:

``` python
from srunx.observability.notifications.legacy_slack import SlackCallback
from srunx.slurm.local import Slurm

callback = SlackCallback(webhook_url="https://hooks.slack.com/...")
client = Slurm()

job = Job(
    name="training_job",
    command=["python", "train.py"],
)
result = client.submit(job, callbacks=[callback])
```

### Template Customization

srunx uses Jinja2 templates for SLURM script generation. You can customize templates by:

1.  Copying default templates from `srunx/templates/`
2.  Modifying them for your needs
3.  Specifying custom template path

### Programmatic Usage

Use srunx from Python code:

``` python
from srunx.slurm.local import Slurm
from srunx.domain import Job, JobResource, JobEnvironment, ContainerResource

# Create client
client = Slurm()

# Define job with conda
job = Job(
    name="my_job",
    command=["python", "script.py"],
    resources=JobResource(
        nodes=2,
        gpus_per_node=1,
        memory_per_node="32GB",
        time_limit="4:00:00"
    ),
    environment=JobEnvironment(conda="ml_env")
)

# Define job with Apptainer container
container_job = Job(
    name="container_job",
    command=["python", "train.py"],
    resources=JobResource(gpus_per_node=2),
    environment=JobEnvironment(
        container=ContainerResource(
            runtime="apptainer",
            image="/path/to/pytorch.sif",
            nv=True,
            mounts=["/data:/data"],
        )
    )
)

# Submit and monitor
result = client.submit(job)
status = client.retrieve(result.job_id)
print(f"Job {result.job_id} status: {status}")
```

## Best Practices

### Resource Planning

1.  **Right-size your jobs**: Don't over-allocate resources
2.  **Use time limits**: Prevent runaway jobs
3.  **Monitor resource usage**: Optimize for future jobs

### Environment Management

1.  **Use environment isolation**: Conda, venv, or containers
2.  **Pin dependencies**: Ensure reproducibility
3.  **Test environments**: Validate before large runs
4.  **Prefer Apptainer for reproducibility**: SIF files are immutable and portable across clusters
5.  **Combine containers with conda**: Use containers for system-level dependencies and conda for Python packages

### Workflow Design

1.  **Break down jobs**: Smaller, focused jobs are easier to debug
2.  **Use dependencies wisely**: Minimize blocking dependencies
3.  **Handle failures**: Design for partial workflow recovery

## Choosing a Cluster

A **cluster** is a job target defined in your user config — either the local
`sbatch` or a host reached over SSH:

``` bash
srunx cluster add local --local                 # submit with the local sbatch
srunx cluster add gpu --host gpu-login --default  # alias from ~/.ssh/config
srunx cluster list
srunx cluster show gpu
srunx cluster test gpu
```

Other subcommands: `srunx cluster update`, `srunx cluster remove`,
`srunx cluster sync`, and `srunx cluster secret set|list|unset`.

### SSH timeouts

srunx gives up on an SSH cluster that stops answering (for example when the
VPN drops) instead of waiting for the operating system's TCP timeout. Two
settings per cluster control this:

| Key | Default | What it limits |
|----|----|----|
| `connect_timeout` | 15 | Each step of opening a connection (TCP connect, SSH banner, key exchange, authentication; with `ProxyJump`, both hops) and of starting a command or a file transfer (opening a channel, the server's answer to the request). |
| `command_timeout` | 60 | How long a running command may send nothing on stdout or stderr, and how long a file upload may wait for an answer. Output on either stream resets it, so a command that keeps printing is not cut off. |

`sbatch` submissions, `srunx sacct` over SSH, the `find` that searches for
log files and the job-state query of `srunx snapshot list` / `prune` can stay
silent for minutes, so they wait at least 300 seconds (or `command_timeout`
when it is larger). When a limit passes, srunx closes the connection and
reports an error that names the host and the limit; the next command opens a
new connection. Values are positive seconds:

``` bash
srunx cluster update gpu --connect-timeout 30 --command-timeout 120
srunx cluster show gpu                       # prints both, marking defaults
srunx config delete command_timeout --cluster gpu   # back to the default
```

rsync, `git push` for snapshots and the snapshot scripts run through the
OpenSSH client and keep their own timeouts.

srunx judges what `sbatch` answered the same way on every path, looking only
at `sbatch`'s own output and exit code (login-script output does not count):

- A `Submitted batch job <id>` line means the job exists, even when `sbatch`
  exited non-zero (for example killed after the controller accepted the job)
  or its exit status was lost.
- If `sbatch` never started (the environment setup or the change to the
  submit directory failed, or `sbatch` was not found), nothing was submitted
  and the submission fails as usual.
- A non-zero exit below 128 without a job id is a rejection, unless the last
  `sbatch: error:` line says the connection to the controller failed after the
  job was sent (for example `Socket timed out on send/recv operation`). The
  controller often queued the job in that case.
- In every other case (the answer never came back, `sbatch` was killed by a
  signal, exit 0 without a job id, such a connection failure, or a login file
  discarded `sbatch`'s output) srunx cannot tell whether the job was queued.
  It reports the submission outcome as unknown instead of a rejection,
  `srunx sbatch` exits 1, and a workflow does not retry that job: check
  `srunx squeue` before you submit it again.

A local cluster's `sbatch` follows the same rule. srunx runs it with
`--parsable`, so a line with only the job id (`<id>`, or `<id>;<cluster>` in a
federation) takes the place of `Submitted batch job <id>`; if lines name
different ids (a site wrapper printed a number too), srunx cannot tell which
is the job and reports the outcome as unknown. If `sbatch` cannot be started
(for example it is not installed), nothing was submitted.

A job that is already running is not resubmitted when the cluster stops
answering: the workflow keeps polling its state until the cluster answers
again.

To limit how long a workflow or sweep on an SSH cluster waits for one job, set
the environment variable `SRUNX_SSH_MONITOR_TIMEOUT` to a number of seconds
(unset, empty or `0` means no limit). When a job reaches the limit, or srunx
stops reading its state for another reason, the job may still be running, so
the workflow fails that job without retrying it, even when the job has
`retry: N`. srunx does not cancel it either. The error names the job id and
its cluster: check it with `srunx squeue --cluster <cluster> -j <id>` and
cancel it with `srunx scancel --cluster <cluster> <id>` before you run the
workflow again. Without `--cluster` these commands ask your default cluster,
not the one the workflow ran on.

While a workflow (or `srunx sbatch --wait` on a local cluster) waits for a
job, srunx asks `squeue` about it first, and only the cluster it submitted to
(`squeue --local`). Slurm can requeue a job under the same id, for example
after `PREEMPTED` or `NODE_FAIL`, while `sacct` still shows the run that
ended. So srunx takes the end state from `sacct` (or `scontrol`) only for a job
that `squeue` no longer lists. While `squeue` lists the job, or any task of an
array or any component of a heterogeneous job, srunx keeps waiting. An array or
a heterogeneous job ends with the most severe end state of its tasks or
components. When `squeue` does not answer, srunx
keeps waiting too, whatever `sacct` says, and warns at most every 5 minutes; on
an SSH cluster `SRUNX_SSH_MONITOR_TIMEOUT` limits that wait. If `squeue` does
not accept `--local` (Slurm before 17.11), srunx asks it again without the
option.

A job that ends in a failure state srunx has no status of its own for
(`NODE_FAIL`, `OUT_OF_MEMORY`, `PREEMPTED`, `BOOT_FAIL`, `DEADLINE`) counts as
failed and is retried like any failed job. If for 5 minutes `squeue` does not
list the job and neither `sacct` nor `scontrol` has a record of it, while both
`squeue` and `sacct` answer, srunx records its state as unknown and does not
retry it. While `sacct` cannot be asked (for example slurmdbd is down), those
5 minutes do not count: srunx keeps waiting and warns at most every 5 minutes.
That wait has a limit: once the job has been missing for 1 hour, counted from
the first check that did not find it, srunx records its state as unknown even
if `sacct` still fails, and logs a warning. On a cluster without accounting
(`sacct` says `Slurm accounting storage is disabled`) `sacct` will never
answer, so the usual 5 minutes apply. An array that `squeue` no longer lists
is also recorded as unknown when `sacct` cannot be asked and `scontrol` only
has records of tasks that have ended: the controller forgets each task a
while after it ends, so those records cannot tell how the whole array ended.

srunx removes inherited `SQUEUE_*` and `SACCT_*` variables before it asks for
a job's state, because they filter what `squeue` and `sacct` print. If your
login files make one of them read-only, srunx cannot ask at all. If
`SLURM_CLUSTERS` names several clusters (or `all`), `squeue` prints the rows
of each without saying which cluster a row comes from, so srunx cannot tell
whether the job is still queued. In both cases the workflow stops watching the
job right away and fails it without resubmitting it, with an error that names
the job id, the cluster and the variable. Remove the `readonly` setting from
your login files, or set `SLURM_CLUSTERS` to the one cluster the job runs on
(or unset it). The same happens on a cluster that does not let your user run
`squeue` (`Permission denied`): srunx cannot tell whether the job is still
queued, so the workflow fails the job without resubmitting it, with an error
that says `squeue` is denied. The Web server, which watches jobs for
notifications and run status, uses `sacct`'s answers on such a cluster
instead and logs one warning.

Every job command (`sbatch`, `squeue`, `scancel`, `sinfo`, `gpus`, `tail`,
`history`, `sacct`, `watch`, `flow run`, `snapshot`) accepts `--cluster <name>`.
Without it, the cluster is chosen in this order:

1.  `--cluster <name>`
2.  `$SRUNX_CLUSTER`
3.  the project's `cluster` (in `.srunx/config.toml`)
4.  `default_cluster` in the user config
5.  otherwise an error — there is no implicit local fallback

A one-line banner on stderr names the cluster and why it was picked; `-Q` /
`--quiet` hides it. There is no `-C` short form (`-C` is sbatch's
`--constraint`).

`srunx scancel <id>` and `srunx tail <id>` without `--cluster` look the job up
in srunx's history: exactly one match selects its cluster (the banner says
`via job history`); no match, or matches on several clusters, is an error asking
for `--cluster`.

`srunx tail` finds a job's log the same way on local and SSH clusters (the
Web UI log view, MCP `get_job_logs` and `flow run` failure output use the same
lookup). It tries, in order:

1.  `scontrol show job` and `squeue` for a job Slurm still knows;
2.  accounting (`sacct`) for a finished job: its `StdOut` / `StdErr` where the
    Slurm version provides them;
3.  a file named after the job ID under the job's `WorkDir`, to depth 3 (this
    covers `--output=logs/%x_%j.log`-style relative paths);
4.  a file-name search (`slurm-<id>.out`, `*_<id>.log`, ...) in an absolute
    `$SLURM_LOG_DIR`, then the current directory (local cluster) or your home
    directory to depth 3 (SSH cluster). `/tmp` is not one of these
    directories. With `--name`, a file named `<name>_<id>.log` / `.out` is
    preferred for stdout; stderr then comes only from a match in the same
    directory, such as `slurm-<id>.err`.

The two searches (steps 3 and 4) accept only regular files you own, under the
directory searched and without control characters in their path, so a file
someone else put in a shared working directory or in `/tmp` is never shown. A
symlinked search directory is followed; symlinks below it are not. Each read
of a file found this way, including later reads of `--follow`, checks again
that it is still a regular file you own and not a symlink; if someone replaced
it, the read fails and the log is looked up again. On an SSH cluster this
check runs just before the file is opened, so a file swapped in that short gap
is not caught; doing so needs write access to the log's directory. Paths that
Slurm itself reports (steps 1 and 2) are used as they are.

`%A`, `%a`, `%j`, `%x` and `%u` in the log path are expanded, so array tasks
such as `srunx tail 123_4` work. For an array's own id (`srunx tail 123`)
srunx shows the log of its started task with the lowest id; when no task has
started it says so and asks for `123_<task>`. For a task that is still
pending (`srunx tail 123_4` while Slurm lists task 4 as pending), the lookup
stops with `task 123_4 has not started` and no directory is searched. When no
log is found, `srunx tail` prints one
`No log found for job <id> (tried: ...)` line and exits 1; when the log exists
but cannot be read (the job is still pending, permission denied, or the file
is a symlink on a local cluster) it prints the reason and exits 1. When the
cluster cannot be reached it reports the connection error and exits 1.

`srunx tail --follow` polls every `--interval` seconds (default 2). When the
log becomes shorter than what was already shown (a requeued job rewrote it),
also while it was being read, a notice is printed and the log is shown again
from its start (from its last lines when that happens during the first read).
Like `tail -f`, srunx notices a rewrite only by the smaller size: a log that
was rewritten and has grown past the shown part again before the next poll is
not noticed. On a local cluster it stops once the job has
finished; over SSH it keeps polling until Ctrl+C, like `tail -f`.

Over SSH the log lookup and reads also work when your login shell on the
cluster is csh or tcsh.

## Configuration

Configuration is TOML, merged from several files:

| File | Contents |
|----|----|
| `/etc/srunx/config.toml` | System config (same schema as the user config) |
| `$XDG_CONFIG_HOME/srunx/config.toml` | User config: `default_cluster`, `[clusters.<name>]`, `[defaults]`, `[notifications]`, `[sync]`, optional `state_dir`, personal per-project overrides `[projects.<name>.clusters.<cluster>]` |
| `<project>/.srunx/config.toml` | Project config (commit it): `name`, `cluster`, `[defaults]`, `[clusters.<cluster>]` (`remote_dir`, `sync`, `exclude`, `[[mounts]]`, `defaults`). No connection settings |

The project config is found by walking up from the current directory, stopping
at a git repository root or `$HOME`; `--project PATH` overrides it. Project
workflows live in `<project>/.srunx/workflows/`.

State (the history DB `srunx.db`, sync locks, the remote-env cache, approved
sync targets) lives in `$XDG_STATE_HOME/srunx` (default
`~/.local/state/srunx`), or in `state_dir` when set in the user config — for
example to keep the DB off an NFS home.

### Default precedence

Job defaults are merged from lowest to highest priority:

1.  built-in defaults
2.  system `[defaults]`
3.  user `[defaults]`
4.  user `[clusters.<c>.defaults]`
5.  project `[defaults]`
6.  project `[clusters.<c>.defaults]`
7.  script `#SBATCH` directives / workflow job fields
8.  CLI flags

Any table may contain `unset = ["key", ...]` to clear an inherited value.

Example user config:

``` toml
default_cluster = "gpu"

[defaults]
log_dir = "logs"

[defaults.resources]
time_limit = "01:00:00"

[clusters.local]
transport = "local"

[clusters.gpu]
transport = "ssh"
host = "gpu-login"          # alias from ~/.ssh/config

[clusters.gpu.defaults.resources]
partition = "gpu"
```

### Extra sbatch options (`defaults.sbatch`)

Site policies that are not resources (excluded nodes, account, requeue, mail
settings, ...) go in a `sbatch` table inside any `defaults` table. Keys are
sbatch long option names without `--`; values are strings or integers, or
`true` for a flag:

``` toml
[clusters.gpu.defaults.sbatch]
exclude = "node[001-004]"
account = "research"
requeue = true
mail-type = "END,FAIL"
```

- Options merge one by one across layers, like `resources.*`, and each one
  shows its source in `--dry-run` and `config show`. Mutually exclusive
  options behave as one key across layers: a project's `requeue = true`
  replaces a user-level `no-requeue = true` (the same for
  `exclusive` / `oversubscribe` and the memory, CPU and GPU spellings).
- Precedence is the same as for resources: command-line flags (own flags,
  native passthrough such as `-x`, or `--sbatch-arg`) beat the script's
  `#SBATCH` lines, which beat these defaults. Equivalent spellings count
  (`-x`, `--exclude`, an unambiguous abbreviation via `--sbatch-arg`;
  `--no-requeue` covers `requeue`; `--mem` covers `mem-per-cpu`). A warning
  is printed when the script contradicts a cluster-specific value.
- Applies to positional scripts (local, SSH, `--snapshot`) and to `--wrap`
  jobs. With a custom `--template`, the template's own `#SBATCH` lines count
  as the script's.
- Allowed keys are the sbatch options srunx passes through (the
  `SBATCH_OPTIONS` table). Options srunx manages itself are rejected with a
  hint (`partition`, `time`, `mem`, ... belong under `resources`; `output` /
  `error` under `log_dir`), and so are `clusters` and options that break
  job-ID parsing (`parsable`, `test-only`, ...). `false` is rejected: drop an
  inherited option with `unset = ["requeue"]` or set the opposite option.
- A configured resource and a configured sbatch option for the same thing
  (`resources.memory_per_node` and `sbatch.mem-per-cpu`) is an error at
  submission unless the script or the command line decides that resource.
- Path values (`input`, `nodefile`, `export-file`) are passed as they are:
  write the path as the cluster sees it.

### Managing config from the CLI

``` bash
srunx config init                    # create the user config with a commented example
srunx config init-project            # create .srunx/config.toml in the current directory
srunx config paths                   # files read, lowest precedence first, plus the state dir
srunx config show [--cluster gpu]    # effective values and the file each came from

srunx config set resources.partition gpu                 # user [defaults]
srunx config set resources.partition gpu --cluster gpu   # user [clusters.gpu.defaults]
srunx config set resources.time_limit 04:00:00 --project # project [defaults]
srunx config delete resources.partition                  # inherit again
srunx config unset resources.partition --project         # explicitly clear (adds to unset)
```

`srunx config set sbatch.requeue true --cluster gpu` and
`srunx config unset sbatch.exclude --cluster gpu` work the same way.

`resources.*`, `environment.*`, `sbatch.*`, `log_dir`, and `work_dir` are stored under
`defaults` (or `clusters.<c>.defaults` with `--cluster`); other keys are
top-level (or `clusters.<c>.<key>` with `--cluster`). Values are parsed as TOML;
bare words are strings.

The old `SRUNX_DEFAULT_*` and `SRUNX_SYNC_*` environment variables no longer
exist; `SRUNX_CLUSTER` is the only environment variable that selects anything.

### Container Defaults

Set a default container in a config file:

``` toml
[defaults.environment.container]
runtime = "apptainer"
image = "/shared/containers/pytorch.sif"
```

The runtime resolution order (highest priority first):

1.  Explicit `--container-runtime` CLI flag
2.  `runtime=` key in `--container` value
3.  Config file setting
4.  `pyxis` (default fallback)

## Troubleshooting

### Common Issues

**Job fails to start**  
- Check resource availability
- Verify environment exists
- Review SLURM script syntax

**Workflow hangs**  
- Check for circular dependencies
- Verify all dependencies are satisfiable
- Review job logs

**Environment errors**  
- Ensure conda/venv paths are correct
- Check environment activation
- Verify package availability

**Container errors**  
- Verify the image path exists and is accessible from compute nodes
- For Apptainer, ensure `--nv` is set when using GPUs
- Check bind mount paths exist on both host and container
- If using `--cleanenv`, pass required environment variables via `env=`
- Apptainer-specific flags (`nv`, `rocm`, etc.) raise an error if used with `runtime=pyxis`

### Debug Mode

Enable debug logging:

``` bash
srunx sbatch -v --wrap "python script.py"
srunx flow run pipeline.yaml --log-level DEBUG
```

Preview job submission (show summary without submitting):

``` bash
srunx sbatch --dry-run --wrap "python script.py"
```

View rendered SLURM scripts:

``` bash
srunx flow run pipeline.yaml --debug
```

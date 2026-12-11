# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Development Commands

### Package Management
- `uv sync` - Install dependencies
- `uv add <package>` - Add new dependency
- `uv run <command>` - Run commands in virtual environment

### CLI Usage

#### Job Management (SLURM-aligned commands)
Command names mirror SLURM's CLI where it makes sense (`sbatch` / `squeue` /
`scancel` / `sinfo`) so a SLURM user can map their muscle memory directly.
srunx-specific commands that don't map to a SLURM binary:

- `history` — srunx's own submission history (SQLite-backed). Named
  `history` rather than `sacct` because its rows come from srunx's
  database, not the cluster's accounting (it only asks `sacct` to refresh
  unfinished rows); only jobs submitted via srunx are listed.
- `gpus` — GPU aggregate summary across partitions.
- `tail` / `watch` — log tailing and cluster watching.

- `uv run srunx sbatch <script>` - Submit a sbatch script (positional, like real sbatch)
- `uv run srunx sbatch --wrap "cmd ..."` - Wrap a command into a SLURM job (mutually exclusive with the positional script)
- `uv run srunx sbatch --cluster <name> ...` - Submit to a configured cluster (local or SSH)
- On a local cluster, `sbatch --parsable`'s answer (`LocalClient.submit`: `srunx sbatch`, workflows, sweeps, MCP) is judged by the SSH sbatch answer rule (see "SSH timeouts" under Clusters; shared `judge_sbatch_answer` in `src/srunx/common/sbatch_answer.py`, #292): a whole `<id>` / `<id>;<cluster>` stdout line is the job id (lines with different ids: a job may exist), a negative return code (signal) is indeterminate, a rejection stays `subprocess.CalledProcessError`, an `sbatch` that cannot start submitted nothing; no timeout
- `uv run srunx squeue` - List active jobs (all users by default — matches native `squeue`). Default columns: Job ID, User, Name, Status, CPUs, GPUs, Elapsed, NodeList
- `uv run srunx squeue -j <job_id>` - Filter to a specific job (replaces the old `srunx status` for active jobs)
- `uv run srunx squeue -u <user>` - Filter to a single user
- `uv run srunx squeue --show-partition --show-limit --show-nodes` - Opt-in columns (each flag adds one)
- `uv run srunx squeue -a` - Shortcut for all opt-in columns at once
- `uv run srunx squeue -i <seconds>` - Live refresh: re-query and redraw in place every N seconds (like native `squeue -i`). Ctrl+C exits
- `uv run srunx squeue --format json` - JSON always includes every field regardless of show flags
- `srunx sbatch` exports `$SRUNX_CODE_DIR` (SSH: remote root of the mount holding the script, else the project's primary mount; local cluster: project root; `--snapshot`: the snapshot dir; unset without a project) so scripts can use the same paths across clusters and snapshots; per-cluster paths go in `[clusters.<c>.defaults.environment.env_vars]`
- `uv run srunx scancel <job_id>` - Cancel a job (without `--cluster`, the job's cluster is looked up in srunx history; 0 or >1 matches is an error — same for `tail`; the banner then says `via job history`)
- `uv run srunx scancel <id> <id> ...` - Cancel several jobs, including array forms (`123` = whole array, `123_4`, `123_[1-3]`; every id is checked before any cluster is contacted: job id 1..4294967293 and task ids 0..4000000, since Slurm stores them as uint32 and a larger number wraps to another job's id; no leading zeros; ranges of comma-separated ids / `start-end` with start <= end; squeue-only range forms like `[1-9:2]` / `[1-5%2]`, `0`, `4294967419` or `123_[3-1]` exit 2 and cancel nothing). The ids go to one native `scancel -v` per cluster; without `--cluster` each id is looked up in history (an array task or range also matches its recorded parent `123`) and the ids are cancelled per cluster, and an id with 0 or >1 history matches cancels nothing (exit 2, every such id named). `-v` matters: without it scancel hides unknown / already-finished ids and exits 0. scancel runs without any `SCANCEL_*` variable (they add filters or prompts; none selects clusters), removed by prefix locally and over SSH (the shared bash `compgen -e` loop that srunx's own queries use, after srunx's environment setup, login profile included). Over SSH srunx joins the setup, that loop, the `SLURM_CLUSTERS` check below and scancel with `&&`, so a setup step that fails or a read-only `SCANCEL_*` variable stops the command before scancel runs; srunx then reports every id as may not be cancelled (naming the read-only variable), and a `--name` / `--state` cancel exits 1, printing one `Error: ...` line that names the variable when one is read-only (#300). Every marker srunx prints there (`srunx-scancel-exit=`, `srunx-scancel-refused=`, `srunx-uid=`) and scancel's first line start on a line of their own, so a login file that leaves its last line unfinished cannot hide them. An inherited `SLURM_CLUSTERS` naming one cluster is kept, because sbatch / squeue / sacct honour it too and the job is there; an empty one is dropped; one naming several clusters (a comma) or `all` stops the cancel before scancel runs (`AmbiguousClustersError`: scancel would act on each listed cluster and the job's cluster is unknown). Over SSH the check runs in the remote shell after the profile, which prints `srunx-scancel-refused=SLURM_CLUSTERS` instead of running scancel; `srunx scancel` then prints one line for that cluster's ids (exit 1). Each id is printed as cancelled (a `Terminating job <id>` line and no error) / not found / not cancelled (scancel's error, e.g. already finished) / may not be cancelled (scancel confirmed nothing); exit 1 unless every id was confirmed. The exit status is not used to judge success (scancel exits with the low 8 bits of a Slurm errno, e.g. 210 for `Access/permission denied`, while the other ids were cancelled). Instead srunx checks that scancel finished: locally a negative return code (killed by a signal), over SSH a missing `srunx-scancel-exit=<n>` marker the remote shell prints after scancel returns (in one group with scancel, so a command stopped before scancel prints none), means nothing is confirmed, because `Terminating` is logged before the kill request (a scancel killed while its shell survives still looks finished). Parsing in `src/srunx/slurm/scancel.py`
- `uv run srunx scancel --cluster <c> --name <name>` / `-n`, `--state PENDING|RUNNING|SUSPENDED` / `-t` - Cancel **your own** matching jobs on `<c>`: an explicit `--cluster` is required ($SRUNX_CLUSTER / project / `default_cluster` are not used), and srunx always adds `--user=<uid>` (`id -u` on the cluster, read from one `srunx-uid=<n>` marker line so login-profile output cannot mix in, failing closed; native scancel only limits filters with `--me`/`--user`, and `--me` needs Slurm 22.05). Prints the job ids and array ranges scancel reported terminating (a range such as `123_[0-99]` counts once, so the number is not a task count), or that nothing matched. A `--name` with a control character exits 2: scancel echoes the name into its stderr, so a newline could forge a `Terminating job` line. Not combinable with ids (exit 2): scancel skips non-matching ids silently. MCP `cancel_job` stays single-id
- Single-id cancels outside the CLI (`cancel()` of the local and SSH clients, the SSH `cancel_job` alias; used by MCP `cancel_job`, Web `DELETE /api/jobs/{id}`, workflow / sweep cancel and the runner's cancel) are `cancel_many([id])`: the same `scancel -v`, id check before any call, environment handling (`SLURM_CLUSTERS` rule above; several clusters raise `AmbiguousClustersError`, a `JobCancelRefusedError`) and marker. They return only when scancel confirmed the cancel and otherwise raise (`srunx.slurm.scancel.raise_unless_cancelled`): `JobNotFoundError` (unknown id), `JobAlreadyTerminalError` (every error says already completing or completed), `JobCancelRefusedError` (other refusal), `SchedulerUnavailableError` (nothing confirmed, or the error says the controller was not reached: `Unable to contact slurm controller`, `Socket timed out`, `Slurm backup controller in standby mode`, `Zero Bytes were transmitted or received`). Web maps them to 404 / 422 / 502 / 502 (an id scancel cannot take is 400). A workflow / sweep cancel counts an already completing / completed job neither as cancelled nor as a warning, and an unknown id the same only when the job's last recorded status is terminal (the controller forgets finished jobs after `MinJobAge`); an unknown id still recorded as running is a warning naming the job (scancel may be asking another cluster). The runner's own cancel of its submitted jobs logs a warning for any failure other than those two
- Argument errors of `scancel` exit 2 with one `Error: ...` line (Click's own parse errors, e.g. an unknown option, still use Typer's box)
- `tail`, the Web logs view, MCP `get_job_logs` and `flow run` failure output find a log the same way on local and SSH clusters (`src/srunx/slurm/logs.py`): `scontrol show job`, then `squeue`, then `sacct` (`StdOut`/`StdErr` when the Slurm version has them, so finished jobs are found too), then a file named after the job ID under the job's `WorkDir` (depth 3, whatever the WorkDir is, `/tmp` included), then a file-name search (`slurm-<id>.out`, `slurm-<id>.err`, `*_<id>.log`, ...; an array task under both `123_4` and its own id; with `--name` a `<name>_<id>.log` / `.out` file wins for its stream and the other stream then comes only from that file's directory; without one each stream takes the first match) in an absolute `$SLURM_LOG_DIR` and the current directory (local) or the home directory to depth 3 (SSH); `/tmp` is not a default search directory. The two searches accept only regular files owned by you, whose path is valid UTF-8 without a control character, under the directory searched (a symlinked search directory is followed, symlinks below it are not), and every read of such a file (also a cached follow location) checks again that it is a regular file of yours, not a symlink; when one is not, the whole read fails and the lookup runs again. Locally the opened file is checked; over SSH the check runs just before the file is opened by path, so a swap in that short gap is not caught (it needs write access to the log's directory, which already lets one redirect the paths Slurm reports). Paths Slurm reports are used as they are. A record covering several array tasks (pending tasks, `ArrayTaskId=3-9`) never names a log: an array's own id (`123`) uses its started task with the lowest id, and with none started the error says to use `123_<task>`. A task a pending record lists (`123_4` in `3-9`) ends the lookup with `task 123_4 has not started`, without searching directories. `%A` / `%a` / `%j` / `%x` / `%u` in the path are expanded. A symlinked log is refused locally. Over SSH every command runs in a login shell, so the search, `$HOME` and each read print random-token marker lines and only the output between them is used (a profile printing on stdout cannot mix in, even without a final newline: each marker starts on a line of its own). Output printed without a final newline glues to the first line of a SLURM answer instead; such an `scontrol` record or `sacct` row is dropped (`sacct` is asked for `JobID` first and each row must start with a job id), never read as a path. The login shell may be csh / tcsh: every remote command is one line with no `!` followed by a character, and paths and names travel with `\0ooo` octal escapes for everything outside printable ASCII, `!` and `\`, decoded on the cluster with `printf %b`. A log shorter than the offset being followed (rewritten by a requeued job), or one that became shorter than the window while it was read (forward and tail reads; its size is measured again after the read), is read again (a forward read from its start, a tail read at its end) and reported as restarted; cut again during that read, nothing is returned and the next read starts at 0. A rewrite is noticed only by that size: a log rewritten and grown past the offset or the read window again before it is measured is not (as with `tail -f`). Offsets and byte caps above 2^62 count as 2^62. An unreachable cluster is reported as a transport error, never as "no log found" (SSH failures are `TransportError`s for every caller of `run_slurm_command` and for MCP's SSH runner)
- `uv run srunx sinfo` - Partition / state / nodelist listing (same columns as native SLURM `sinfo`)
- `uv run srunx sinfo --cluster <name>` - Query a remote cluster via SSH adapter (#139)
- `uv run srunx sinfo --partition gpu --format json` - Partition rows as JSON
- `uv run srunx gpus` - GPU aggregate summary (what the old `srunx sinfo` showed)
- `uv run srunx gpus --cluster <name> --partition gpu` - GPU summary scoped to one partition on a remote cluster
- Where a cluster denies `sinfo` to the user (`Permission denied` / exit 126), `sinfo`, `gpus` and `watch resources` exit 1 naming the command and cluster; `watch cluster` exits 1 when its first report hits the denial (later scheduled reports log it and continue); MCP resource tools return `unavailable`; `/api/resources` returns 502 with the message; the Web snapshotter warns once. There is deliberately no `squeue`-based fallback (it sees only visible jobs). See `SchedulerCommandDeniedError` in `src/srunx/common/exceptions.py`
- `uv run srunx history` - DB-backed submission history (srunx's own SQLite). Only jobs submitted via srunx are listed. Rows whose recorded status is not terminal are refreshed first: grouped by cluster and batched, `squeue` first and `sacct` only for the jobs `squeue` does not list as active (#285: the accounting DB lags the controller, so `sacct` alone moved RUNNING jobs back to PENDING and missed just-submitted jobs). One `squeue` and at most one `sacct` per 500 jobs per cluster, both with `SLURM_TIME_FORMAT=%s` and `SLURM_BITSTR_LEN=0`, without inherited `SQUEUE_*` / `SACCT_*` variables (unset by a POSIX `sh` loop before the command, written without `!` so a csh / tcsh login shell does not expand it as a history event; the loop runs in a new `sh`, so a variable the profile made read-only is dropped too; a login profile's `SQUEUE_STATES=PENDING` would hide running tasks), and through the resolver the clients' `queue_by_ids` uses (`src/srunx/slurm/state_query.py` → `resolve_queue_by_ids`): array parents folded from task rows (a running or pending task row in `squeue` answers the parent; otherwise `sacct`'s rows, a finished parent's duration spanning first task start to last task end when every task has both times, an active parent gets none), a parent with a row that cannot be parsed is `UNKNOWN`, and a task id is never answered by a range row. For a job `squeue` lists (its default filter: pending, running, suspended, completing, ...; finished jobs are not listed) the start is stored and the time used so far is shown as its duration (a pending job's `%S` is an expected start and is dropped). Since `squeue` lists every unfinished job, a job it does not list has ended: when `sacct` still calls it unfinished (PENDING, RUNNING, ...), accounting has not recorded its end yet, so it is shown `UNKNOWN` with `state_source` `accounting_behind` and not stored (storing it moved jobs backwards, RUNNING to PENDING or COMPLETING to RUNNING), with one warning per cluster naming the jobs. `squeue` exiting with `Invalid job id` means "not in the queue" only when it was asked for one id (with several it omits unknown ids and exits 0); any other `squeue` failure makes the cluster unavailable, never "not found". Each cluster is queried in the calling thread and bounded by its transport (SSH: the cluster's `connect_timeout` / `command_timeout`, local: the 60 s subprocess timeout; plus `timeout 20` on each command when available), and the result is stored in `jobs` with compare-and-set (a row whose status changed since it was read, or is terminal, is left alone and shown as stored, status, end and duration together; with the status unchanged a stored duration is never made smaller, also not by `squeue`'s time used after a requeue) plus a `poller` transition. Jobs with an open watch are shown refreshed but never written (the ActiveWatchPoller owns them: a status without a transition would be reverted by it, a transition would suppress its notification). A cluster that cannot be queried in time (not configured, SSH failure, timeout, `squeue` failed) shows its rows as `UNKNOWN` with one stderr warning per cluster. When `sacct` is needed and fails (no slurmdbd, timeout), the `squeue` answers are still shown and stored, and only the jobs that needed `sacct` (array parents included) are `UNKNOWN` (`unavailable`), with one warning per cluster naming them; a job neither command reports, or whose rows could not be read, is also shown `UNKNOWN` (one warning per cluster naming it). `UNKNOWN` is never stored. See `src/srunx/observability/history_refresh.py`
- `uv run srunx history --no-refresh` - Pure DB read, no scheduler contact
- `uv run srunx history --format json` - Rows as JSON with the stored ISO 8601 times (UTC `...Z` for submission times and times the refresh wrote; `completed_at` written by the ActiveWatchPoller may be naive cluster-local time, left as is), plus `scheduler_key` and `state_source` (`history` = recorded value, `squeue` / `sacct` = refreshed now by that command, `unavailable` / `accounting_behind` / `not_found` = shown as `UNKNOWN`). The table shows Submitted in local time with its UTC offset
- `uv run srunx history -j <job_id>` - Filter history to a specific job (replaces `srunx status` for finished jobs)
- `uv run srunx history --cluster <name>` - Scope history to a single cluster's jobs (`scheduler_key` filter: `local` / `ssh:<cluster>`)
- `uv run srunx sacct` - Real SLURM `sacct` wrapper (cluster accounting DB — includes manual sbatch jobs, needs slurmdbd). Default columns: Job ID, User, Name, Partition, State, ExitCode, Elapsed
- `uv run srunx sacct -a -S now-1day` - All users over the last day (like native `sacct -a -S now-1day`)
- `uv run srunx sacct -j <job_id>` / `-u <user>` / `-s FAILED,TIMEOUT` / `-p <partition>` - Standard sacct filters
- `uv run srunx sacct --show-steps` - Include `.batch` / `.extern` sub-step rows
- `uv run srunx tail <job_id>` - Show the last 10 lines of the job log (matches native `tail`; use `-n N` for a different cap, at most the last 16 MiB, `--all` to dump the whole file; `--name` helps the file-name search). The log is written raw: stdout to stdout, a separate stderr file to stderr. No log found exits 1 with one `No log found for job <id> (tried: ...)` line; a log that cannot be read (job still pending, permission denied, symlink) exits 1 with the reason
- `uv run srunx tail <job_id> --follow` - Stream job logs through periodic `tail_log_incremental` polls on both transports; tune with `--interval <seconds>` (default 2s). A poll that fails (no log yet, SSH hiccup) prints a dim notice once and keeps polling. A log rewritten from the start (requeued job) prints `(log file was rewritten; reading it from the start)` and is shown again from its start. On a local cluster it ends once the job is in a terminal state (after one last poll); over SSH it runs until Ctrl+C

`sbatch` accepts the standard SLURM short flags (`-J` / `-N` / `-c` /
`-t` / `-p` / `-w` / `-D`) and `--gres=gpu:N`. `-n` is also accepted, but
(per the parity section below) as a real-sbatch passthrough for
`--ntasks`, not a modeled srunx option. srunx-specific extensions
(`--cluster` / `--project` / `--conda` / `--venv` / `--container` / `--template` / etc.)
layer on top. `status` was intentionally dropped — use `squeue -j <id>` for
active jobs or `history -j <id>` for finished jobs.

##### `sbatch` flag parity with real SLURM

`srunx sbatch`'s own flag spellings now match real `sbatch` exactly — same
spelling, same meaning, everywhere:

- **`-Q` is `--quiet`, `-q` is `--qos`** (a value option), matching real
  `sbatch`/`squeue`/`scancel`. srunx never defines its own `-q`.
- **Native sbatch options srunx doesn't model itself pass straight
  through** — `--array`, `--qos`, `--dependency`, `--output`, `--error`,
  `--exclusive`, `--mail-type`, and the rest of the table in
  `src/srunx/common/sbatch_options.py` (`SBATCH_OPTIONS`) are
  recognized in all their real forms (`--array=1-10`, `--array 1-10`,
  `-a 1-10`, `-a1-10`) and forwarded to the actual `sbatch` invocation.
  Options with an *optional* argument (`--exclusive`, `--nice`, ...) only
  accept a value via `=` (matching `getopt_long`'s optional-argument
  rule) — a bare `--exclusive script.sh` cannot swallow the script path.
  **Long-option abbreviations are not recognized here** (unlike real
  `sbatch`'s `getopt_long`) — use `--sbatch-arg=--arr=1-10` to opt in to
  an abbreviation explicitly.
- **`--sbatch-arg <token>`** is the escape hatch for any sbatch option
  the table above doesn't cover yet — pass one raw `-`-prefixed token,
  repeatable.
- **A handful of sbatch spellings are rejected outright**, by exact match
  and by prefix-match *within the reject list* (so a hand-written
  `--sbatch-arg=--pars` is caught too; an abbreviation typed directly as
  `srunx sbatch --pars` is never recognized by the table in the first place
  and Click rejects it as an unknown option — same exit 2, different message):
  `--parsable`, `--test-only`, `--quiet`/`-Q`, `--wrap`, `--help`/`-h`,
  `--usage`, `--version`/`-V`. These would either corrupt srunx's job-ID
  parsing (`--test-only`, `--parsable`), silently swallow the job-ID
  output (`--quiet`), or bypass srunx's own script/`--wrap` handling.
- **Passthrough always wins over srunx's own generated flags** — e.g.
  `--log-dir L --output O` expands to
  `--output=L/... --error=L/... --output=O`; sbatch's own "last wins"
  rule means the user's `--output=O` sticks (and `--error` still comes
  from `--log-dir`). Same precedence applies against `--wrap`'s
  template-rendered `#SBATCH` directives.
- **`-v`/`--verbose` and `--wait` are srunx's own flags**, not real
  sbatch's `--verbose`/`--wait` — `srunx sbatch -v` controls srunx's own
  output, and sbatch's `-W`/`--wait` (block until the job completes,
  scheduler-side) isn't exposed at all (different meaning from srunx's
  own `--wait`, which polls after submission).
- **Job ids are strings.** Array task ids (`123_4`) stay intact end to end:
  `JobSnapshot` / `BaseJob.job_id`, local and SSH clients, accounting
  filters, the DB (`jobs.job_id` is `TEXT`, V7), repositories, pollers, Web,
  CLI and MCP. The JSON `job_id` is a string in `--format json` output and
  in the Web API (`"123"`, `"123_4"`), never a number. Parsing and
  comparison live in `src/srunx/domain/job_ids.py` (`normalize_job_id`,
  `base_job_id`, `array_task`); only `srunx/snapshot/` (lease files keep the
  integer base id) and that module may call `int()` on a job id
  (`tests/architecture/test_job_id_types.py`). A query for an array's parent
  id (what `sbatch --array` prints) aggregates the task and range rows
  (`123_[5-9]`) under it (`src/srunx/slurm/array_state.py`): non-terminal
  while any is active, otherwise the most severe accounting state, `UNKNOWN`
  (non-terminal) when accounting is unavailable. Range rows never decide a
  single task's state. A heterogeneous job is folded the same way: `squeue`
  and `sacct` print one row per component (`123+0`, `123+1`; `het_job_id`
  in `src/srunx/domain/job_ids.py`) and none for the id `sbatch` printed, so
  those rows answer for `123` (active while a component is listed active,
  otherwise the most severe component state, the #297 rule for a lagging
  `sacct` included), and `scontrol show job 123`'s component records
  (`HetJobId=123`) are folded likewise. A component id is never a job id
  srunx takes; `srunx squeue` / `list_jobs` still skip such rows.
  When `squeue` answered, a job, array parent or task it did not list while
  `sacct` still calls it unfinished is `UNKNOWN` (#297, see the
  ActiveWatchPoller bullet below). Over SSH, `queue_by_ids` reads the
  `squeue` and `sacct` output only after a random marker line the remote
  shell prints right before the command (after the login files and the
  unset loop), so login output without a final newline cannot hide the first
  row; without that line the command counts as not answered. The same line
  is printed on stderr (when stderr is closed, `exec 2>&-` in a login file,
  that `printf` fails and the command still runs), and only stderr after it
  is read, so a login file printing `Invalid job id` while `squeue` failed
  is not "not in the queue" (without the stderr line, nothing on stderr
  counts). `squeue` runs with `2>&1`, so its own `Invalid job id` and
  refusals come on stdout after the marker, also where a login file
  discarded, merged or closed stderr (a purged job is still answered); the
  rows parser skips such lines. Over SSH an
  `scontrol show job` answer (the last fallback, for a job neither `squeue`
  nor `sacct` has; asked by the local client too) counts only as the job's
  own record: several records, or for a bare id an array's
  (`ArrayJobId=<id>`), are `UNKNOWN`, because the first `JobState=` is one
  task's (`scontrol_job_snapshot` in `src/srunx/slurm/parsing.py`). When an
  array's records have all ended, they do not name its end state either
  (the controller drops each task's record `MinJobAge` after it ended, so
  the worst task may be gone): the monitors count the array as unknown to
  every command (`unseen`); other callers get `UNKNOWN`. Both
  clients' `query_states` return the same states as a `QueueAnswer`
  (`src/srunx/slurm/protocols.py`) that also says whether `squeue` answered,
  why not, which ids `sacct` answered, why `sacct` could not answer, and which
  ids no command had a row or record for (`unseen`: the parent of an array
  srunx recorded is still answered `UNKNOWN` then) (the workflow monitors and
  the ActiveWatchPoller use it, #299).
  The `queue_by_ids` lookups (local and SSH; the ActiveWatchPoller, both
  clients' `status` (the local one asks `squeue` first too since #304, and
  raises `JobNotFoundError` when no command knows the job (`squeue`, `sacct`,
  `scontrol`), `SchedulerUnavailableError` when neither `squeue` nor `sacct`
  can be run and `scontrol` has no record; `retrieve` and
  `srunx.utils.get_job_status` stay plain `sacct`), MCP `get_job_status`
  details and `wait_for_job`) run `squeue` / `sacct` with `SLURM_BITSTR_LEN=0`, as the `history`
  refresh does, because otherwise both cut array expressions at 64 bytes; over
  SSH the variable is exported in the environment setup so the command still
  runs the discovered SLURM binary. They also run without inherited `SQUEUE_*` /
  `SACCT_*` variables (`QUERY_ENV_PREFIXES` in `src/srunx/common/slurm_env.py`:
  `SQUEUE_STATES` / `SQUEUE_ARRAY` / `SACCT_FEDERATION` ... would filter or
  reshape the rows), dropped locally from the subprocess environment and over
  SSH by a bash `compgen -e` loop after the environment setup, login profile
  included (a read-only one fails the command, exit 1, after printing `srunx-unset-failed=<NAME>` on stderr). srunx's other own
  queries drop them the same way (#296): the snapshot prune / list job-state
  query, the `snapshot lease` lookup and the bind-time cluster lookup of
  `sbatch --snapshot` (`slurm_runner` in `src/srunx/snapshot/gc.py`), and the
  scontrol / squeue / sacct calls of the log lookup (CLI `tail`, Web, MCP
  `get_job_logs`). The runner that drops them also runs other commands of the
  lookup: for CLI `tail` on a local cluster every command (`find` included);
  for CLI `tail` and Web over SSH the `$HOME` lookup and tail reads (`find` and
  forward reads keep the variables); for MCP `get_job_logs`, the `$HOME` lookup and over SSH
  every read (tail and forward), while its `find` keeps them, locally too.
  Over SSH a read-only variable fails every command of that runner. The
  user-facing `srunx squeue` / `srunx sacct` / `srunx sinfo` keep the user's
  own variables on purpose, as the native commands do. A row of a requested
  array that still
  cannot be read (`<id>_...`) makes the parent `UNKNOWN`, never an aggregate
  of the readable rows.

##### Script defaults (`#SBATCH` vs config)
`srunx sbatch script.sh` parses the script's `#SBATCH` directives (the set in
`DIRECTIVES` in `src/srunx/runtime/sbatch/resolve.py`) and forwards a
configured default only for options the script does not set and the user did
not type. Built-in defaults are never forwarded (Slurm has its own). A warning
is printed when the script contradicts a *cluster-specific* default
(`[clusters.<c>.defaults]`). `--gres` is passed through verbatim (and covers
`gpus_per_node`). `--clusters` / `-M` is rejected anywhere (CLI, passthrough,
or `#SBATCH`) — srunx's own `--cluster` picks the target. `--unset KEY`
(repeatable) drops an inherited default for one submission; `--dry-run` shows
the selected cluster and each value's source.

Other sbatch options are configured per option in a `defaults.sbatch` table
(any defaults layer, e.g. `[clusters.<c>.defaults.sbatch]` with
`exclude = "node[001-004]"`, `requeue = true`; keys are `SBATCH_OPTIONS` long
names without `--`, validated in `src/srunx/common/sbatch_options.py`). Same
rule as above: forwarded (script and `--wrap` jobs, including `--snapshot`)
only when neither the script (or a custom `--template`) nor the CLI sets the
option in any spelling; equivalence groups (`requeue`/`no-requeue`,
`exclusive`/`oversubscribe`, memory/CPU/GPU spellings) count as one option,
and across layers the higher layer's member replaces the lower one's. A
configured resource and a configured sbatch option deciding the same thing
is an error. `--unset sbatch.<opt>` / `--unset sbatch` drop them.

##### Auto-sync + in-place execution

When the positional script lives under one of the current project's mounts on
the target SSH cluster (`mount.local`), srunx:

1. **Auto-rsyncs** that mount to the remote (`mount.remote`) under a
   per-mount file lock (default ON; opt out with `--no-sync` or
   `[sync] auto = false`). The first sync to a remote path that has not been
   approved before asks for confirmation; `--yes`/`-y` approves it
   non-interactively (approved targets are recorded in the state dir, see
   `src/srunx/sync/approval.py`).
2. Translates the script path to its remote equivalent and invokes
   `sbatch` **directly on the remote file** — no tmp copy, no
   ``-o $SLURM_LOG_DIR/%x_%j.log`` auto-injection, your script's own
   `#SBATCH` directives win.
3. ``cd``s into the script's mount-translated parent directory before
   sbatch, so relative paths inside the script (e.g.
   ``#SBATCH --output=./logs/%j.out``) resolve where you'd expect.

Generated artifacts (``--wrap``, ``--template``, workflow ShellJobs
with Jinja substitution) always go through the historical
``$SRUNX_TEMP_DIR`` upload path because the rendered bytes have no
canonical home in the mount.

Mounts come from the project config: the project root maps to
`[clusters.<c>] remote_dir` (default: the remote
`$XDG_DATA_HOME/srunx/workspaces/<name>-<hash>`), plus any extra
`[[clusters.<c>.mounts]]` (`name` / `local` / `remote` / `sync` / `exclude` /
`gitignore`).

Sync settings live under `[sync]` in the user (or system) config
(`$XDG_CONFIG_HOME/srunx/config.toml`):

```toml
[sync]
auto = true
lock_timeout_seconds = 120
warn_dirty = true
require_clean = false
owner_check = true
verify_remote_hash = false
gitignore = true
```

Per-invocation overrides: `srunx sbatch --sync` / `--no-sync` /
`--force-sync`. (The old `SRUNX_SYNC_*` env vars no longer exist.)

##### Git-ignored files are not pushed (#266)
Every push of a configured mount (`cluster sync`, sbatch / `flow run`
auto-sync, MCP `sync_files` / `inspect_mount`, Web sync routes) skips the
untracked paths that `git -C <mount.local> ls-files --others --ignored
--exclude-standard --directory` reports, when `mount.local` is in a git work
tree (`.gitignore`, `.git/info/exclude` and `core.excludesFile` all apply;
tracked files are still sent). They go to rsync as anchored, wildcard-escaped
excludes via `--exclude-from`, each in both NFC and NFD form (macOS git
reports names precomposed while the disk may hold them decomposed). Not a work
tree, or no `git`: no filter. A git error inside a work tree, or an ignored
name containing a line break, fails the push with nothing sent. See
`src/srunx/sync/gitignore.py`.

- **Mirrors never delete ignored paths.** `ls-files` only knows local paths,
  so a `--delete` push first dry-runs, asks `git check-ignore` which deletion
  candidates are ignored (remote-only `outputs/`, an old `.env`) and protects
  them with `P` rules (`--filter=merge`, with their parent directories) for the
  real run; previews (`--dry-run`, `inspect_mount`) and the `max_delete` count
  show the protected result. A pull with `--delete` protects the local ignored
  paths the same way (they never reach the cluster); ignored remote content is
  still pulled. A protected directory is not descended into, so a parent kept
  for an ignored file also keeps its other cluster-only contents (`logs/other.txt`
  stays next to a protected `logs/run.env` when `logs/` is gone locally).
- **Copies uploaded before this filter existed stay on the cluster** (an old
  `.env`, a venv): they are excluded now, so no sync reports, overwrites or
  mirrors them away. Delete them on the cluster by hand; the `cluster sync`
  summary says so whenever something is skipped.
- **A git-ignored job script is refused** (`sbatch` exit 2 incl. `--dry-run`,
  `flow run` exit 2, MCP `usage_error`, Web workflow run HTTP 422 with the run
  marked failed) when it would run in place from a
  synced mount with the filter on: the sync never uploads it, so the cluster
  would run a stale copy. Web sweep cells upload their scripts instead of
  running them in place, so a Web sweep is not refused. Un-ignore it
  (`git add -f`) or set `gitignore = false`
  on the mount. A workflow ShellJob whose Jinja render changes the script is
  uploaded as a rendered copy and is not refused. A run that does not sync
  (`--no-sync` on `sbatch` / `flow run`, MCP `sync=False`) is not refused
  either: nothing is pushed, so the cluster's copy is used as is, as for a
  `sync = false` mount.
- **A mount whose root is itself git-ignored** (e.g. an extra `data/` mount
  when `data/` is in `.gitignore`) is not filtered — git only reports the root
  as ignored, and excluding it would send nothing. `cluster sync` and the
  auto-sync notice say so; use the mount's `exclude` for files that must stay
  local. Its scripts are uploaded, so they are not refused, and a `--delete`
  push mirrors it without protecting anything.

Setting: mount `gitignore`, else the project's `[clusters.<c>] gitignore`
(root mount only; also allowed in the user's `[projects.<name>.clusters.<c>]`),
else `[sync] gitignore` (default `true`). `srunx cluster sync` (incl.
`--dry-run`) prints the count and first few skipped paths; auto-sync prints it
once per (cluster, remote mount), remembered in
`<state_dir>/gitignore-notices.json`; MCP `sync_files` push returns
`gitignored_skipped` / `gitignored_sample`. The upload manifest's inventory
uses the same filter, and its exclude fingerprint carries a fixed
`<git-ignored paths>` marker rather than the paths, so a new ignored file does
not reset it.

##### Configuration (TOML, layered)
Files (see `src/srunx/common/paths.py`; `srunx config paths` lists them):

- System `/etc/srunx/config.toml` and user `$XDG_CONFIG_HOME/srunx/config.toml`:
  `default_cluster`, optional `state_dir`, `[defaults]`, `[clusters.<c>]`
  (connection + `[clusters.<c>.defaults]`), `[notifications]`, `[sync]`, and
  personal per-project overrides `[projects.<name>.clusters.<c>]`.
- Project `<root>/.srunx/config.toml` (meant to be committed): required
  `name`, optional `cluster`, `[defaults]`, `[clusters.<c>]` with
  `remote_dir` / `sync` / `exclude` / `[[mounts]]` / `defaults`. Connection
  settings are not allowed. Discovered by walking up from cwd, stopping at a git
  root or `$HOME`; `--project PATH` overrides. Project workflows live in
  `<root>/.srunx/workflows/`.
- State (`$XDG_STATE_HOME/srunx`, or `state_dir`): `srunx.db`, `locks/`,
  remote-env cache, approved sync targets.

Job-default precedence (low → high): built-in, system `defaults`, user
`defaults`, user `clusters.<c>.defaults`, project `defaults`, project
`clusters.<c>.defaults`, script `#SBATCH` / workflow job fields, CLI flags.
Any table may contain `unset = [...]` to clear an inherited key.
`SRUNX_DEFAULT_*` env vars no longer exist.

- `uv run srunx config show [--cluster C] [--project PATH]` - Effective config with each value's source
- `uv run srunx config paths` - Files read, in precedence order, plus the state dir
- `uv run srunx config init [--force]` / `config init-project [PATH] [--name N]`
- `uv run srunx config set KEY VALUE [--cluster C] [--project]` - `resources.*` / `environment.*` / `log_dir` / `work_dir` go under `defaults` (or `clusters.<c>.defaults` with `--cluster`); other keys are top-level or `clusters.<c>.<key>`. `--project` edits the project file (`--project-path` to pick it)
- `uv run srunx config delete KEY` / `config unset KEY` (both take `--cluster` / `--project` / `--project-path`) - Remove a key from one file / add it to that table's `unset`

##### Cluster selection (unified CLI)
`--quiet`'s short flag is `-Q` (not `-q`) to match real sbatch/squeue/scancel,
where `-q` is short for `--qos` (a value-taking option). On `sbatch`, `-q <value>`
already works as the `--qos` passthrough (see the sbatch section above). On the
other commands (`squeue` / `scancel` / `sinfo` / …), which have no `--qos`, `-q`
is simply an unknown option and exits 2.

All job-management commands above accept `--cluster <name>` / `--quiet`
(no `-C` short form: `-C` is sbatch's `--constraint`). Resolution order:
1. `--cluster <name>`
2. `$SRUNX_CLUSTER` (the only selection env var)
3. the project's `cluster` (`.srunx/config.toml`)
4. the user config's `default_cluster`
5. otherwise an error — there is no implicit local fallback

A one-line banner on stderr always names the cluster and why it was chosen —
e.g. `● Connected to user@host (cluster: <name> · via --cluster)` for SSH, or
`● Local SLURM (cluster: <name> · via default_cluster)`. `--quiet` suppresses
it. MCP never resolves implicitly (see "MCP server" below): every cluster-touching tool takes an explicit `cluster`.

`--profile` / `--local` / `$SRUNX_SSH_PROFILE` / `srunx ssh ...` are gone.
History is keyed by (cluster, job_id); the DB scheduler key is `local` or
`ssh:<cluster>`.

#### Watching / monitoring
- `uv run srunx watch jobs <job_id>` - Block until a job reaches a terminal state
- `uv run srunx watch jobs <job_id> --continuous` - Stream state transitions (no timeout)
- `uv run srunx watch jobs --all` - Watch every user job
- `uv run srunx watch jobs <job_id> --interval 30` - Custom polling interval
- `uv run srunx watch resources --min-gpus 4` - Block until N GPUs are free
- `uv run srunx watch resources --min-gpus 2 --continuous` - Stream GPU availability changes
- `uv run srunx watch resources --min-gpus 4 --partition gpu` - Scoped to one partition
- `uv run srunx watch resources --cluster <name> --min-gpus 4` - Works over SSH clusters too (reads partitions through the cluster's transport)
- `uv run srunx watch cluster --schedule 1h --notify $WEBHOOK` - Periodic cluster reports

#### Clusters
- `uv run srunx cluster list` - List configured clusters
- `uv run srunx cluster show [NAME] [--project PATH]` - Connection, defaults, and the project's mounts on it
- `uv run srunx cluster add NAME --local | --host ALIAS | --hostname H [--username U --key-file K --port P --proxy-jump J --description D --snapshot-root R --connect-timeout S --command-timeout S] [--default]` - Add a cluster to the user config
- `uv run srunx cluster update NAME ...` - Change connection settings
- SSH timeouts (#282), per cluster in `[clusters.<c>]` (`connect_timeout`, `command_timeout`; positive seconds, SSH clusters only; set with `cluster add/update --connect-timeout/--command-timeout`, reset with `srunx config delete connect_timeout --cluster C`; `cluster show` and MCP `show_cluster` print the effective values). `connect_timeout` (default 15) bounds each step of opening a connection (TCP connect, banner, key exchange, authentication; both hops of a `ProxyJump`) and of starting a command or the SFTP session (channel open, the server's answer to the exec / subsystem request, which paramiko itself waits for without a limit, and the SFTP version handshake). `command_timeout` (default 60) is how long a running command may send nothing on stdout or stderr (output on either resets it; a stall limit, not a total), how long its exit status may take after the output ends, and how long an SFTP request may go unanswered. `sbatch` submissions, `srunx sacct` over SSH, recursive log searches (`find`) and the snapshot list / prune job-state query (one `sacct` per 500 jobs, run over paramiko) use `max(command_timeout, 300)`. SFTP opens on first use, not at connect. On a timeout srunx raises `TransportTimeoutError` naming the host and the limit, closes the connection, and the next call reconnects. Every SSH `sbatch` path (uploaded and in-place scripts) runs sbatch between per-call marker lines on stdout and stderr (a random token, matched as whole lines) and judges only sbatch's own output and exit code with one rule (`_run_sbatch` / `_sbatch_job_id` in `src/srunx/ssh/core/slurm.py`): a whole `Submitted batch job <id>` stdout line (optionally `on cluster <c>`) means the job exists, even with a non-zero or lost exit status (logged); no begin marker on either stream and a non-zero shell exit means sbatch never ran (environment setup or `cd` failed), so nothing was submitted (a begin marker on stderr only, or no marker with exit 0, means a login file discarded the output while sbatch ran: unknown unless a job id line reached stderr); exit 1-127 without a job id is a rejection unless the last `sbatch: error:` line is a communication failure after the request may have reached slurmctld (`Socket timed out on send/recv operation`, `Zero Bytes were transmitted or received`, `(send failure)` / `(receive failure)` / `(shutdown failure)`, `Message send failure`, `Message receive failure`, `Communication shutdown failure`, and the reply-side `Protocol authentication error`, `Unexpected message received`, `Insane message length`; `(connect failure)` and `Communication connection failure` are rejections, the request never left). Everything else (a lost answer: timeout, dropped connection, no exit status or end marker; a signal exit of 128 or more; exit 0 without an id; such a communication failure) raises `SbatchIndeterminateError`: a job may exist, so the workflow runner never retries it (the job fails with "submission outcome unknown ... check squeue"), a snapshot keeps its provisional lease, and `srunx sbatch` exits 1 on every route with "a job may exist; check `srunx squeue` before submitting again". A local cluster's `sbatch` uses the same decision (see the local `sbatch` bullet under Job Management). While a job is monitored, a poll that gets no answer (`TransportError`: stalled command, failed reconnect) counts as "no answer this round": the monitor keeps polling (one warning per 5 minutes) and never resubmits a job whose id is known. With `SRUNX_SSH_MONITOR_TIMEOUT=<seconds>` set (opt-in; unset, empty, `0` or not a number means no limit) the monitor of a workflow / sweep job on an SSH cluster gives up after that long with `SSHMonitorTimeoutError`. It, and any other way the monitor stops once the job has an id (a status query failing with something other than a `TransportError`, a closed executor pool), is a `JobOutcomeUnknownError` carrying `job_id` and `cluster` (the SSH client's cluster name; `src/srunx/common/exceptions.py`): the workflow runner fails the job without retrying it, even with `retry: N`, does not cancel it and does not dump its logs ("Job <name> (job id <id>): monitoring stopped before the job ended, not retried ... check `srunx squeue --cluster <c> -j <id>` and cancel it (`srunx scancel --cluster <c> <id>`) before running it again"; without a known cluster the commands have no `--cluster`, and then ask the default cluster); the run or sweep cell ends `failed` with that message (#291). A rejection before any job id is still retried. The workflow monitors (SSH client, pooled SSH executor, local client and the local `sbatch --wait`; `src/srunx/slurm/monitor.py`) ask the controller first (#299): each poll is the client's `query_states([id], own_cluster=True)`, judged by `EndWatch`. Its `squeue` is `squeue --local` (only the cluster srunx talks to, so in a federation a sibling cannot answer for the job; asked once more without the option, and from then on by that client, when getopt rejects `--local` itself: Slurm before 17.11, an `unrecognized option` line naming `--local`, glibc or musl form; a login file's rejection of another option does not count). Over SSH it runs as `squeue ... 2>&1` followed by `printf '\nsrunx-squeue-exit=%s srunx-clusters=%s\n' "$?" "${SLURM_CLUSTERS-}"`, and `squeue` answered only when that is the last line of the output read after the answer marker, with exit 0 (or, asked for one id, a non-zero exit with `Invalid job id` in squeue's own output: its stderr goes to stdout, so a login file that discarded, merged or closed stderr cannot hide it). When `squeue` did not answer, the monitor's query asks nothing else (a `sacct` that timed out used to hide a `squeue` denial). A state from `sacct` or `scontrol` counts only when `squeue` answered, because a requeued job's accounting record still shows the finished run (`PREEMPTED`, `NODE_FAIL`, ...) while the controller lists the job again under the same id. So: `squeue` did not answer (failed, no marker or exit line) means no end, whatever `sacct` says, and the monitor keeps polling with a warning at most every 5 minutes per job; when it answered, its row, or for a job it no longer lists the `sacct` / `scontrol` state, is the state; `UNKNOWN` (accounting behind, #297, or an unreadable or array row) keeps polling with a warning; a job that for 300 s no command has a row or record for (`QueueAnswer.unseen`; `squeue` does not list it, `sacct` has no row, `scontrol` no record), while `squeue` and `sacct` answer, is `NOT_FOUND`, recorded `UNKNOWN` with a warning and not retried. While `sacct` cannot be asked (`accounting_error`) that wait is reset, with a warning at most every 5 minutes, so a short accounting outage does not make a finished job `NOT_FOUND`; but a job missing from every answer for 1 hour (`NOT_FOUND_WITHOUT_ACCOUNTING`, counted from the first poll that missed it) is `NOT_FOUND` even while `sacct` keeps failing (warning), and `Slurm accounting storage is disabled` (sacct on a cluster without `AccountingStorageType`; `accounting_disabled` in `src/srunx/slurm/parsing.py`) does not reset the wait, since no later `sacct` can answer there. An array `squeue` no longer lists whose `scontrol` records have all ended is unseen too, so it also ends `NOT_FOUND` (not by its worst remaining task). Once `squeue` answered, an SSH transport error of `sacct` (a timeout on every poll) is an accounting failure (`accounting_error`, so the 1 hour limit applies) and `scontrol` is still asked; one of `scontrol` too leaves the job without a state that poll. Only `squeue` failing that way is a missed poll. A local `sacct` that cannot be started (`PermissionError`, ...) is an accounting failure; `scontrol` is still asked. The end states are every SLURM end state srunx knows (`SLURM_TERMINAL_JOB_STATES`, built from `SEVERITY` in `src/srunx/slurm/states.py`: the one set of end states srunx uses, also for `srunx history`, the ActiveWatchPoller's job watches and workflow runs, `terminal` notifications, MCP `wait_for_job`, workflow cancel and local `tail --follow`, #298) and `NOT_FOUND`; `NODE_FAIL` / `OUT_OF_MEMORY` / `PREEMPTED` / `BOOT_FAIL` / `DEADLINE` are recorded `FAILED` and retried like any failed job (the local monitor used to poll forever in them, #294). `SPECIAL_EXIT`, `REVOKED` and the requeue states keep it polling (the job can run again). A read-only `SQUEUE_*` / `SACCT_*` variable in the login environment (`QueryEnvironmentError`, from the unset loop's `srunx-unset-failed=<NAME>` line) and `SLURM_CLUSTERS` naming several clusters or `all` where `squeue` runs (`AmbiguousQueryClustersError`: `--noheader` hides squeue's `CLUSTER:` lines, so a row may be another cluster's job; the rule `scancel` uses; on a local cluster checked in srunx's own environment before `squeue` runs) end the monitor at once with `JobOutcomeUnknownError` (job id, cluster and variable in the message; not retried). So does a cluster that denies `squeue` to the user (`SchedulerCommandDeniedError`, as for `sinfo`: exit 126 or a `squeue: Permission denied` line on squeue's own output, locally also a `PermissionError` starting it; the message says `'squeue' is denied`). A paramiko or socket failure of the query is a `TransportError` (no answer this round). OpenSSH subprocesses (rsync, snapshot scripts, `git push`) keep their own timeouts. See `src/srunx/ssh/core/connection.py`
- SSH settings come from OpenSSH: every connection runs `ssh -G <host>` (the OpenSSH client must be installed) and uses what it prints, so `~/.ssh/config` behaves as for `ssh` (multi-name `Host` lines, `Include`, `Match`, first value wins; `Match exec` runs). A mistyped `--host` alias is not detected until the connection fails. Only a single-hop `ProxyJump` is supported; see `src/srunx/ssh/core/ssh_config.py`
- `uv run srunx cluster update NAME --snapshot-root <path>` - Set where `--snapshot` stores per-commit snapshots on the cluster (absolute or `~`-relative, charset `[A-Za-z0-9._/~+-]`, no `..`; empty string resets to the default `~/.local/share/srunx/snapshots`). Must lie outside every mount (`cluster sync --delete` mirrors mounts)
- `uv run srunx cluster remove NAME` - Remove a cluster from the user config
- `uv run srunx cluster test [NAME]` - Check reachability (and cache the remote `$HOME` / XDG dirs)
- `uv run srunx cluster secret set NAME KEY [--from-env VAR]` - Store a secret (value via hidden getpass prompt, or `--from-env VAR`; NO inline value argument)
- `uv run srunx cluster secret list [NAME]` - List secret KEY names (values are never printed)
- `uv run srunx cluster secret unset NAME KEY` - Remove a secret
- `uv run srunx cluster sync [NAME] [--mount M] [--project PATH]` - Sync a project mount (default: the one owning cwd)
- `uv run srunx cluster sync --dry-run` / `--pull` / `-e PATTERN` / `--yes`
- `uv run srunx cluster sync --delete` - Mirror: also delete destination files missing from the source

##### Sync is additive by default
`RsyncClient.push()` defaults to `delete=False`, so **no** caller inherits
mirror semantics by accident — a sync adds and updates, and leaves
destination-only files (checkpoints, job logs, job outputs) alone. Mirroring
is opt-in per call site: `srunx cluster sync --delete`, the Web
file/template/job sync routes (`delete=True` explicit), and MCP
`sync_files(delete=True)`. This is the standing fix for the incident where
auto-sync silently pruned remote-only outputs; see
`src/srunx/sync/mount_helpers.py`.

The trade-off is that a locally deleted file stays on the cluster, where a job
can still import it. MCP exposes `inspect_mount` for that — read-only, reports
cluster-only paths. It is a separate tool rather than a flag on `sync_files`
because an inspection has to be documented as unconditionally safe: folding it
into `sync_files` meant one `delete` argument carrying both "show me what a
mirror would remove" (harmless) and "remove it" (destructive), and an agent
reading the data-loss warning avoids the argument entirely — losing the safe
inspection with it.

`inspect_mount` narrows the raw candidates using a **manifest** — a record of
what srunx uploaded, kept at `<mount.remote>/.srunx-manifest.json` (mode 0600;
paths stored in rsync's escaped form so they compare against a deletion
preview). A path that is in the record but no longer local is stale code;
output a job wrote at a path of its own was never uploaded, so it is not in the
record and cannot be reported, which holds even when the mount's excludes miss
an output directory. That is the whole point: excludes separate the two only as
well as they are maintained, and a real mount here had four stale scripts
buried among 39 artifacts because `dist/` was missing from them.

Only path names are recorded, not contents, so a path that is *both* recorded
and job-written stays ambiguous — a job that overwrote a file srunx sent keeps
its path, and a file deleted in the gap between srunx's inventory and rsync's
own walk is recorded without having been sent. Proving otherwise needs a
content hash per file on every sync, which is out of scope; the report is for a
human to read, and srunx never deletes on its own.

The set recorded is the inventory taken **before** the transfer, not after.
Scanning afterwards is wrong in both directions: a file created mid-sync would
be recorded though rsync never sent it (and could then name a job's output for
deletion), while a file deleted mid-sync would be dropped though rsync did send
it — leaving it on the cluster, permanently unrecordable, with the report still
calling itself complete.

The record fails **closed**: no record yet, an unreadable one, or a changed
exclude filter all report `stale_uploads_known: false` rather than an empty
list, because "cannot tell" presented as "clean" is how a stale module keeps
running unnoticed. Written only after a successful sync (and after hash
verification, like the owner marker), accumulating on an additive sync and
replaced by a mirror. See `src/srunx/sync/manifest.py`, whose module docstring
also records the gaps left open on purpose.

##### Commit snapshots (`sbatch --snapshot`, `snapshot create`, `snapshot lease`, `snapshot list`, `snapshot prune`)
Auto-sync runs the script from a mutable mount at job *start*, so a later sync
changes the code under pending, running, and requeued jobs. `--snapshot` runs
the job from a read-only, per-commit git worktree on the cluster instead
(SSH clusters only; issue #247).

- `uv run srunx sbatch --snapshot --cluster <name> job.sbatch` - Snapshot HEAD of the repo in cwd and submit the script from it
- `uv run srunx sbatch --snapshot-rev <REV> --cluster <name> job.sbatch` - Snapshot another revision (implies `--snapshot`)
- `uv run srunx snapshot create [REV] --cluster <name>` - Ensure the snapshot exists; stdout is only the absolute snapshot path (status on stderr), no lease is written
- `uv run srunx snapshot lease <REV|SNAPSHOT_PATH> <JOBID>... --cluster <name>` - Protect an existing snapshot for jobs submitted outside `sbatch --snapshot` (plain `sbatch` from a driver on the cluster, hand-built dependency chains / arrays using a `snapshot create` path): writes one bound lease per job (per array base id: task ids of one array share one lease); stdout is one lease path per lease (status and notes on stderr)
- `uv run srunx snapshot list [--cluster <name>] [-f/--format table|json] [--size]` - Every repo and snapshot under the cluster's snapshot root: state (`complete` / `incomplete` / `missing`), last-requested time (marker mtime), each lease (state, job id, profile, cluster, live job state) and queued jobs that reference the snapshot path. A scheduler failure only shows job states as `unknown` with a warning (exit stays 0). JSON carries every field
- `uv run srunx snapshot prune [--older-than 7d] [-n/--dry-run] [-f/--force] [--include-unbound] [--cluster <name>]` - Remove snapshots no pending, running or requeue-able job can use. Prints one `keep` / `remove` line per snapshot with the reason, then asks `Remove <n> snapshot(s)?` unless `-f`; `-n` prints the plan only

Behaviour:
- Layout: `<snapshot_root>/<repo_id>/{repo.git, trees/<sha>/, trees/<sha>.complete, leases/<id>.json, .lock}`. `repo_id` is `<repo name>-<12 hex of the root commit>`, shared by every linked worktree of one repo. The commit is pushed (only missing objects) to the bare repo with the remote git binary the probe validated (>= 2.17); the cluster needs no GitHub access.
- The script path is the one in the commit (the local file need not exist, and job name / `#SBATCH` directives are read from the commit). Default job cwd is the snapshot dir matching your local cwd, else the snapshot top; `-D/--chdir` still wins. Job env gains `SRUNX_CODE_DIR` (snapshot path) and `SRUNX_SNAPSHOT_SHA`; these override a same-named `--env`. `jobs.metadata` records `{"snapshot": {repo_id, sha, path, lease_id}}`.
- No auto-sync, no mount lock, the script need not be under a mount. Rejected with exit 2: `--wrap`, `--template`, a local cluster, an explicit `--sync`, `--force-sync`, a missing positional script. `--no-sync` is accepted. `--dry-run` validates locally and prints the plan with no remote call.
- Local validation fails closed (exit 2): not a git repo, shallow clone, submodule, LFS filter, script missing / symlink / directory in the commit, and tracked changes whenever the commit equals HEAD (untracked files only warn). Remote, push, lock, and sbatch errors exit 1.
- Lease: a `provisional` lease is written before `sbatch` and rewritten as `bound` (with the job id) after. It is deleted only when nothing was submitted: sbatch never ran, or it refused the job under the SSH sbatch answer rule (see the SSH timeouts bullet: exit 1-127, no job id, last `sbatch: error:` line not a communication failure). Any outcome where a job may exist keeps it and warns with its path, so a later prune cannot remove code under a job that may exist.
- **The snapshot is read-only, so the job cannot write into its default cwd.** srunx warns (does not reject) when `--chdir` is missing or relative and `--output` is missing or relative, or `--error` is relative. Pass an absolute `--output` / `--error` (or `--log-dir`) or an absolute `-D`. Relative paths in `-D/-o/-e` resolve inside the snapshot.
- Locking: one `mkdir`-based lock per repo, held for seconds inside a single remote script and released by a shell `trap`. Waiters retry for about 120 s and the lock is **never broken automatically**. After a timeout the error prints the lock path and owner; once you have confirmed the owner is dead (e.g. a killed client or crashed node), remove it manually with `rm -rf <snapshot_root>/<repo_id>/.lock`.
- Reuse trusts a tree that is a real directory at the same HEAD with a regular marker file; it does not re-hash contents. srunx requires every directory from `/` down to the snapshot root, repo dir, `trees/` and `leases/` to be owned by you (ancestors: you or root) and not replaceable by other users (not group/other-writable, except sticky dirs like `/tmp`). A directory you own with no group/other execute bit and no ACL (for example `$HOME` at 0700) shields everything below it, so a group-writable `~/.local` under it is fine; otherwise it exits 1 with code 32 naming the directory. Fix it with `chmod go-w <dir>` or choose a `snapshot_root` under a private directory.
- `snapshot lease` (issue #253): the target is a git revision of the repo in cwd (resolved locally to `repo_id` + sha; nothing is pushed, so a dirty work tree is fine) or an absolute `<snapshot_root>/<repo_id>/trees/<40 hex>` path as `snapshot create` prints it (normalised, charset `[A-Za-z0-9._/+-]`; the remote resolves it and requires the cluster's own snapshot root, else exit 2). Everything is checked before anything is written, all or nothing: job ids (`123` or an array task `123_4`; anything else exits 2), the snapshot (a read-only lookup that creates nothing and runs the same trust checks; missing or incomplete exits 1), and every job. Each job gets one bounded lookup (`squeue -h -j <id> -O ArrayJobID,Cluster,State,UserName`, then `sacct -n -P -X -j <id> -o JobID,Cluster,State,User`, each under `timeout 10` when available, without inherited `SQUEUE_*` / `SACCT_*` variables as in prune), judged by stdout and exit codes only: rows naming exactly one job on exactly one cluster are found; no `squeue` row (an error exit or none, but not a timeout) and `sacct` exit 0 with no row is not found (exit 1, MCP `not_found`); anything else (the query could not run, `sacct` failed or timed out, `squeue` timed out and accounting has no row yet, unparsable or ambiguous rows) means the scheduler could not answer (exit 1 with that reason, MCP `unavailable`). The bind-time lookup of `sbatch --snapshot` is unchanged (it never fails a submission). Leases store the array base id the lookup reports, as `sbatch --snapshot` does for arrays: `123_4` is looked up and leased as `123`, and a raw task id (`$SLURM_JOB_ID` inside a task, e.g. `130` for `123_4`) is normalised to `123` too, so prune matches the `sacct` rows (`123_4`) and keeps the snapshot while any task is active. stderr notes (they do not stop the lease) say when an id was leased as its array, when a job has already ended (its lease only holds until `--older-than` has passed), and when a job belongs to another user. Then one remote script takes the repo lock, re-checks the snapshot, refreshes its marker (as a reuse does) and writes the leases, reporting each one on stderr as it is written. The leases have the `sbatch --snapshot` schema and file naming (`bound`, job id, recorded cluster) plus `"source": "lease"`, which prune ignores, so prune judges them the same way. If the write fails part way (lease write refused, timeout, lost connection) the error lists the leases already written and says rerunning is safe (it only adds duplicate leases); failures before the first write (lock timeout, trust checks, missing snapshot, marker refresh) wrote nothing. There is no `snapshot create --lease-job`: a job id exists only after the submission, so run `snapshot lease` after `sbatch`; the `create` just before it refreshed the marker, and a lease-less snapshot needs 7 days since then before prune may remove it.
- `chmod -R a-w` only prevents accidental writes; it is not tamper protection. Prefer `snapshot prune` (below) to deleting by hand. If you must, make only the directories writable (`find <tree> -type d -exec chmod u+rwx {} +`) before `rm -rf`; a recursive `chmod -R u+w` would also change files hardlinked from outside the store.

Prune (`snapshot list` / `snapshot prune`, SSH clusters only; a local cluster exits 2):
- Fail closed: a snapshot is removed only when every fact needed to call it dead was positively confirmed; everything else is kept. If the scheduler cannot be queried (`squeue` fails, a section is missing, a row cannot be parsed, no SLURM runner) nothing is deleted and the exit code is 1; an unavailable `sacct` or `scontrol` only makes the affected jobs `unknown` (kept). There is no flag to assume unknown jobs finished.
- Job states come from the cluster through the SSH client's SLURM environment (the discovered SLURM directory is put on `PATH`; inherited `SQUEUE_*` / `SACCT_*` variables are unset after the login profile, because a profile's `SQUEUE_PARTITION` / `SQUEUE_ACCOUNT` / `SQUEUE_QOS` / `SQUEUE_NAMES` would hide a running job's row from the path-reference guard (#296); a variable that cannot be unset (read-only) fails the whole query, so nothing is deleted, exit 1), judged only by stdout and exit codes (stderr is never inspected): `squeue -h -a -t all` for the current user, `sacct` (`State`, `End`, `Cluster`; `End` as epoch seconds), `scontrol show config` for `MinJobAge` (best effort) and `scontrol show job` for ids nobody else answered. Any `squeue -t all` row, in any state (finished jobs stay in the scheduler's memory and can be requeued), makes the job active; `scontrol` can never make a job terminal. Terminal needs no `squeue` row and only terminal `sacct` rows. A missing clock or `sacct` output section fails the whole query (nothing is deleted, exit 1); an unavailable `sacct` makes the jobs `unknown`, and so does one malformed `sacct` row (nothing in that section is trusted).
- A bound lease's terminal state is used only when the lease records the cluster it was submitted to and that name equals the `Cluster` of the job's `sacct` rows (`lease from another cluster`, `lease cannot be verified against this cluster` otherwise). The cluster is recorded at bind time with one bounded lookup, `squeue -h -j <id> -O Cluster` (answered by slurmctld, no accounting lag) and then `sacct -j <id> -X -n -P -o Cluster`, each wrapped in `timeout 10` when available and run without inherited `SQUEUE_*` / `SACCT_*` variables, as the prune query; it never fails the submission. A lease without a recorded cluster (lookup failed, or written by an older srunx) is never verifiable: its snapshot is kept with `lease cluster unknown` until removed by hand. No time- or profile-based guess is made (a profile is not a cluster, and a job id alone is not an identity). `sbatch --snapshot` rejects `-M/--clusters` (exit 2), including as a `#SBATCH` directive in the script, because the lease would name the wrong cluster.
- A snapshot is removed when its leases are all dead (job ended more than `--older-than` ago) or it has none, and it was last requested (marker mtime) longer ago than `--older-than`; lease-less snapshots (and incomplete trees, marker-only entries) additionally need 7 days (`max(--older-than, 7d)`). Leases without a snapshot are removed once dead. A repo with an unreadable lease (every entry of `leases/` counts, hidden or oddly named files too: a symlink, not valid JSON, mismatched id, or a name other than `<32 hex>.json`) keeps every snapshot in it; a repo whose directories fail the Phase 1 trust checks, or whose `repo.git` is a symlink or not owned by you, is skipped with the reason.
- `--older-than` takes `<N>d`, `<N>h` or `<N>m`; below `1h` exits 2 before any remote call. When `MinJobAge` is readable it must also be at least `MinJobAge + 10 minutes` (exit 2, nothing deleted); when it is not readable only the 1 hour floor applies.
- `--include-unbound`: without it a provisional lease (an `sbatch` whose outcome was unknown) always keeps its snapshot. With it, a provisional lease older than `max(--older-than, 24h)` counts as dead (unless a queued job's working directory or command names the snapshot), with one stderr warning per such lease, because a job may still exist.
- Path-reference guard: for every snapshot, whatever its leases, a `squeue -a -t all` row whose working directory or command contains `<repo_id>/trees/<sha>` keeps it (`referenced by job <id>`). A job submitted outside `sbatch --snapshot` (for example a plain `sbatch` using a `snapshot create` path) has no lease unless `snapshot lease` gave it one; without one it is protected only by this guard and the 7 day floor for lease-less snapshots, and a job that names the snapshot only through an environment variable or a script argument (neither working directory nor command) is not detected.
- Reuse refreshes the marker: `snapshot create` / `sbatch --snapshot` / `snapshot lease` of an existing snapshot touches `trees/<sha>.complete` under the lock, so its mtime means "last requested". If the touch fails or does not advance, the reuse fails (remote exit 33) rather than handing out a snapshot prune may delete.
- Deletion: the decision is made locally from one read-only inventory; per repo, one remote script takes the Phase 1 lock, requires `repo.git` to be a real directory you own (else every sha is `FAILED repo-git` and nothing is touched), recomputes each snapshot's fingerprint (marker and tree mtime, every entry of `leases/` that names the sha, with mtimes) and removes a sha only if unchanged (otherwise `CHANGED`, reported as kept, not an error). Per sha, in order: rename the tree to `trees/.trash.<sha>.<token>` (if that fails nothing else is touched), remove the marker, delete the `refs/srunx/snapshots/<sha>` ref, delete exactly the expected lease files; each step is checked and a failure reports `FAILED <sha> <step>` and stops that sha. Then `git worktree prune`. The results are printed and flushed before the lock-free trash sweep (only exact `.trash.<40 hex>.<32 hex>` real directories you own; others are reported and left), so a sweep cut short by a timeout still reports the removals (with a warning and exit 1) and the next prune finishes it. A leftover trash directory from an interrupted prune is cleaned by the next real prune, not by `-n`.
- Never touched: `.lock`, `repo.git`, the repo directory, `trees/`, `leases/`, unrecognised entries, anything in a skipped repo. No `git gc` is run (objects of a pruned commit are reclaimed by git's own gc later). Emptied repo directories stay until removed by hand.
- Exit codes: option errors, `--older-than` below the floor or `MinJobAge + 10 min`, a non-SSH cluster, an unknown cluster and a literal root/mount conflict exit 2; inventory failure, scheduler failure, a lock timeout or script failure in any repo (the other repos are still processed) and any `FAILED` sha exit 1; a declined prompt or `-n` exits 0, a closed stdin aborts with 1.

##### Account secrets (`cluster secret`)
Secrets (API keys etc.) are stored in a single **remote** `0600` file per
account (not per cluster), `$HOME/.config/srunx/secrets.env` (parent dir
`~/.config/srunx` is `0700`), as `export KEY='...'` lines. The path is keyed by
remote account (`$HOME`), not by local cluster name — the cluster you
pick selects the account, so the same file is shared by any
cluster pointing at that account (this avoids rename-orphaning and cluster-name
mismatches between machines). The value is captured only via a hidden getpass
prompt or `--from-env VAR` — never an inline command argument — and never
lands in the local config, command-line args, or log output. Writes are
atomic (temp file in the same dir + `mv`) with a symlink/foreign-owner guard.
`secret list` prints KEY names only. The old `srunx ssh env` /
profile-`custom_env_vars` mechanism (which stored env vars in local plaintext
config) has been removed entirely.

On submit over SSH, when the account's secret file exists srunx sources it into
the submission shell — `if [ -r '<path>' ]; then set -a; . '<path>'; set +a; fi`
(non-blocking: always exits 0 so an unreadable/removed file never fails the
actual squeue/scancel/sbatch) — before the job-level `--env` exports (a `--env`
key still wins over a same-named secret). Because the secret must reach the job, `--export=ALL` is added to the
remote `sbatch` whenever job env vars are present **or** the secret file exists;
that deliberately overrides a script's own `#SBATCH --export=NONE`. With neither
job env vars nor a secret file, `--export=ALL` is not added and the script's own
export policy wins.

#### MCP server (`srunx-mcp`)
Source: `src/srunx/mcp/` (`app.py` singleton + `blocking_tool`, `transport.py`,
`helpers.py`, `tools/*.py`, registered by `server.py`). It gives an agent the
same job, sync, snapshot and workflow operations as the CLI.

- **Explicit cluster, never ambient.** Every cluster-touching tool requires a
  non-empty `cluster`; an omitted or empty value fails even when
  `$SRUNX_CLUSTER`, the project's `cluster` and `default_cluster` are set.
  Project mounts come from an explicit `project` root, never from the
  server's cwd (`snapshot_create` / `snapshot_lease` reject a relative
  `project`). `validate_workflow` / `get_workflow` / `get_config` take an
  optional `cluster` that only selects configuration (no scheduler contact);
  `validate_workflow` / `get_workflow` / `list_workflows` also take `project`.
- **Responses** are `{"success": true, ...}` or `{"success": false, "error",
  "error_code", ...}`. Codes (`error_from_exception` in `mcp/helpers.py`):
  `usage_error`, `submit_failed` (with `outcome_unknown: true` when sbatch was
  sent and a job may exist: its answer was lost or showed neither a job id
  nor a rejection, or, with `job_id` and `cluster`, a submitted job's monitor
  stopped before the job ended: a plain `run_workflow` run that finished
  within `wait_seconds`, #291; a sweep cell keeps the job id and cluster in
  its error text; check `list_jobs` before submitting again),
  `needs_approval`, `lock_timeout`,
  `mount_busy` (+ `held_by`), `sync_failed`, `log_not_found`,
  `log_unreadable`, `not_found`, `already_terminal`, `target_mismatch`,
  `unavailable` (scheduler / sacct could not answer, the SSH cluster could
  not be reached, or an SSH command passed the cluster's timeout; nothing
  was submitted, so asking again is safe: never an empty success),
  `plan_token_mismatch`, `snapshot_failed`, `internal_error`. Job ids are
  strings.
- **Tools.** Jobs: `submit_job` (sbatch parity incl. `script_path`, `sbatch_args`,
  `snapshot`, `dry_run`; plans through `runtime/sbatch`), `list_jobs`,
  `get_job_status`, `cancel_job` (`scancel -v`, success only when scancel
  confirmed the cancel: `not_found` unknown id, `already_terminal` already
  completing or completed, `submit_failed` refused (also `SLURM_CLUSTERS`
  naming several clusters), `unavailable` nothing
  confirmed or the cluster unreachable, `usage_error` an id scancel cannot
  take, before any cluster call), `get_job_logs`, `wait_for_job`, `job_history`
  (srunx SQLite; refreshes non-terminal rows from the given `cluster` only, as
  `srunx history` does, unless `refresh=false`; unlearnable states are
  `UNKNOWN` plus `warnings`, not an error), `sacct` (cluster accounting). Cluster: `sinfo`,
  `get_resources`, `wait_for_gpus`, `list_clusters`, `show_cluster`
  (`env_var_names` only), `test_cluster`, `config_paths`, `get_config`.
  Sync: `sync_files` (`direction`, `exclude`), `inspect_mount`. Snapshots:
  `snapshot_create`, `snapshot_lease` (`snapshot_path`, or an absolute `project`
  + `rev`; `job_ids`; notes in `warnings`), `snapshot_list`, `plan_snapshot_prune`, `prune_snapshots`.
  Workflows: `create_workflow`, `get_workflow`, `validate_workflow`,
  `list_workflows`, `run_workflow`, `get_workflow_run`, `list_workflow_runs`,
  `cancel_workflow_run`. Templates: `list_templates`, `show_template`.
  Notifications: `list_endpoints` (names only), `attach_notification`.
- **Not exposed over MCP:** endpoint creation, cluster add / update / remove,
  config set / unset / delete, secrets. No tool output contains secrets file
  values, webhook URLs or key file contents
  (`tests/integration/test_mcp_secret_exposure.py`). Configured `env_vars`
  appear by name only (`env_var_names` in `get_config`, `show_cluster` and
  `get_workflow`'s jobs);
  `srunx config show` still prints their values for the user.
- **Never blocks the event loop.** Cluster-touching tools are `async def`
  (`wait_for_job`, `wait_for_gpus`, `run_workflow`) or registered with
  `@blocking_tool()`, which runs the body in an anyio worker thread (with a
  copy of the context).
- **Snapshot prune is plan then apply.** `plan_snapshot_prune(cluster,
  older_than)` is read-only and returns `removals`, `kept`, `scheduler_ok`
  and a `plan_token` (digest of the removals, their fingerprints, the policy
  and the cluster). `prune_snapshots(cluster, plan_token, older_than)`
  re-plans, returns `plan_token_mismatch` (zero deletions) unless the token
  still matches, and returns `unavailable` when the scheduler cannot be
  queried. It never prompts and has no `include_unbound`; the rules in the
  "Prune" section above apply unchanged. Shared code: `snapshot/gc.py`
  (`plan_token`, `execute_prune`).
- **Guards:** `tests/architecture/test_mcp_tool_surface.py` pins the tool
  set and which tools are cluster-touching;
  `tests/integration/test_mcp_explicit_cluster.py` exercises them with ambient
  selection set; `tests/architecture/test_import_layers.py` forbids `cli`,
  `mcp` and `web` importing each other (only `cli.commands.ui` → `web`).

##### Asynchronous workflow runs (`run_workflow`)
`run_workflow` returns as soon as the run exists: validation, guards, sync
approval, mount locks, rsync and row creation happen inside the tool call (and
fail fast there), then a worker thread
(`runtime/workflow/background.py`, `BackgroundRunRegistry`) executes the run
and closes the SSH pool, mount locks and run lock when it ends. The response
carries `run_id` (plain) or `sweep_run_id` (sweep) with `finished: false`;
`wait_seconds` (max 300) waits that long and returns the results when the run
finished in time. Context scopes (`project_scope`, `activate_config`) are
entered and left in the tool call; the worker activates its own copy.
`WorkflowRunner` job threads run inside a copy of the submitting thread's
context (`submit_in_context`), so they see the same active config.

- `get_workflow_run` / `list_workflow_runs` report status, per-job ids and
  states (or sweep cells + counters), the recorded target `cluster`, and
  `orphaned` / `in_process`.
- `cancel_workflow_run(run_id, kind, cluster)` verifies `cluster` against the
  run's recorded target first (`target_mismatch` changes nothing), then sets
  the cancel event and runs the shared cancel service
  (`runtime/workflow/cancel.py`; Web uses it too): scancel of the run's jobs,
  `cancelled` status, watches closed. `cancelled_job_ids` lists the jobs
  scancel confirmed, `warnings` the ones it did not; a job that had already
  ended is in neither (an unknown id only when its last recorded status is
  terminal). A cancelled run ends `cancelled`, never
  `failed`. Cancel is checked before each submission and retry (event and DB
  status, so a Web / other-process cancel is seen), inside the job monitor
  loops, and in sweep cells. A worker that stops on cancel scancels every job
  it submitted.
- **Run locks** (`runtime/workflow/run_lock.py`): an `flock` on
  `<state_dir>/locks/run-<kind>-<id>.lock` (one file per run, kept after the
  run ends) owned by the process running the run, taken under the creation
  lock before the rows are visible; if it cannot be taken the new rows are
  finalized `failed` before the creation lock is released. Every plain run and
  sweep has one, whichever surface started it: the MCP worker, the CLI
  (`WorkflowRunner.run` for a row it creates itself, after validating the job
  selection; `SweepOrchestrator.run` / `materialize_owned`), the Web sweep
  task, and for a Web plain run the Web process's `RUN_LOCK_KEEPER`
  (`web/run_ownership.py`), which releases it once the poller has finalized
  the row. A Web process that runs no active-watch poller
  (`SRUNX_DISABLE_POLLER=1`, `SRUNX_DISABLE_ACTIVE_WATCH_POLLER=1`,
  `uvicorn --reload`) releases a Web plain run's lock right after submission
  instead; at startup a Web process whose poller runs adopts unfinished Web
  plain runs with an open watch. Helpers: `runtime/workflow/ownership.py`. An
  owner finalizes the row before it releases the lock (an exception ends the
  run `failed`, a cancel `cancelled`; a failed status write is retried 3
  times), so a non-terminal run whose lock is free is `orphaned: true`: its
  process died, was interrupted with Ctrl+C, or the Web server stopped, and
  jobs already submitted may still run. A CLI / MCP plain run is then not
  resumed; a sweep may be resumed by the reconciler. For a Web plain run it
  means no Web process holds the run: a polling Web process may still
  finalize it through its open watch. `orphaned: null` means the run never
  had a lock (created before run locks, or a sweep cell, which is owned
  through its sweep).
- **Reconciler rule:** `SweepReconciler` resumes a sweep only if it wins the
  sweep's run lock (non-blocking, under the creation lock) and holds it for
  the resumed run's lifetime; a live sweep (CLI, Web or MCP) is never resumed,
  and one whose process died is.
- **Held mounts:** the registry records mounts held by background runs from
  lock acquisition to release; `submit_job` / `sync_files` / another
  `run_workflow` on a held mount return `mount_busy` with `held_by` at once
  instead of waiting for the flock timeout.

#### Workflows
- `uv run srunx flow run <yaml_file>` - Execute workflow from YAML
- `uv run srunx flow run <yaml_file> --validate` - Validate without executing (replaces the old `flow validate` subcommand)
- `uv run srunx flow run <yaml_file> --cluster <name>` - Run on an SSH cluster; auto-syncs each touched mount **once** + holds the per-mount lock across every job in the workflow (Phase 2 of #135)
- `uv run srunx flow run <yaml_file> --cluster <name> --no-sync` - Skip rsync but still hold the per-mount lock (race-free submission against existing remote state)
- ShellJobs whose `script_path` lives under a synced mount and whose Jinja-rendered bytes match the source bytes are **executed in place** on the remote — the user's own `#SBATCH --output=` directives win, no tmp copy.

#### `--wrap` (real sbatch parity)
- `uv run srunx sbatch --wrap "cmd1 && cmd2"` runs both commands on the compute node — internally wrapped as `srun bash -c '...'` so shell operators (`&&`, `|`, `>`, `;`) evaluate where the user expects (closes #138).

#### Configuration
- `uv run srunx config show` - Show current configuration
- `uv run srunx config paths` - Show configuration file paths

#### Templates
- `uv run srunx template list` - List available SLURM script templates
- `uv run srunx template show <name>` - Show template contents
- Submit with a specific template: `srunx sbatch --template <name> --wrap "<cmd>"`

### Testing
- `uv run pytest` - Run all tests
- `uv run pytest --cov=srunx` - Run tests with coverage
- `uv run pytest tests/domain/test_jobs.py` - Run specific test file
- `uv run pytest -v` - Run tests with verbose output

### Test layout rules (KEEP THESE TO AVOID FUTURE TECH DEBT)

The `tests/` tree mirrors `src/srunx/`. New tests must follow this 1:1
correspondence so the test for any source module is mechanically findable
without grep:

1. **`tests/X/test_Y.py` tests `src/srunx/X/Y.py`.** No exceptions inside
   subpackages. If `src/srunx/observability/monitoring/job_monitor.py`
   exists, its tests live in `tests/observability/monitoring/test_job_monitor.py`.
2. **Only top-level srunx modules go to `tests/` root.** Currently that's
   `tests/test_callbacks.py` (covers `srunx.callbacks`) and
   `tests/test_utils.py` (covers `srunx.utils`). Don't add new files at
   `tests/` root unless `src/srunx/<name>.py` is also at the top level.
3. **Cross-cutting tests get their own dir, NOT the root.**
   - `tests/integration/` — end-to-end / multi-module scenarios.
   - `tests/architecture/` — codebase-wide invariants (import-layer lint
     etc.).
4. **Every test subpackage has an `__init__.py`.** This prevents pytest
   collection-name collisions when two unrelated subpackages happen to
   share a test filename (e.g. multiple `test_protocols.py`).
5. **No path tricks like `Path(__file__).parent.parent / "src" / ...`.**
   They tie tests to a specific filesystem layout and break the moment
   the test file moves. Use the public API for resource discovery —
   e.g. `from srunx.runtime.templates import get_template_path` for
   built-in templates, `importlib.resources` for package data.
6. **Test isolation in `tests/conftest.py`:** the autouse fixture
   `_isolate_srunx_dirs` (and the `reset_config` fixture) neutralise
   developer-machine state: `XDG_CONFIG_HOME` / `XDG_STATE_HOME` point at
   tmp dirs, the user config gets a single `local` cluster as
   `default_cluster`, and `$SRUNX_CLUSTER` is cleared. When adding a new env-driven
   surface, extend these fixtures rather than relying on
   `@patch.dict(os.environ, {}, clear=True)` (which over-clears and
   clobbers the XDG isolation set by the autouse fixtures).

### Direct Usage Examples

#### Job Submission
- `uv run srunx sbatch --wrap "python train.py" --job-name ml_job --gpus-per-node 1`
- `uv run srunx sbatch --conda ml_env --nodes 2 train.sh`
- `uv run srunx sbatch --wrap "python eval.py" --gres=gpu:4`  # SLURM-native --gres form

#### Monitoring Workflows
```bash
# Submit a job and watch until completion
job_id=$(uv run srunx sbatch --wrap "python train.py" --gpus-per-node 2 | grep "Job ID" | awk '{print $3}')
uv run srunx watch jobs $job_id

# Wait for GPUs to become available, then submit
uv run srunx watch resources --min-gpus 4
uv run srunx sbatch --wrap "python train.py" --gpus-per-node 4

# Continuously watch all user jobs with notifications
uv run srunx watch jobs --all --continuous --interval 30

# Send periodic cluster reports
uv run srunx watch cluster --schedule 1h --notify $SLACK_WEBHOOK

# Check current resource availability
uv run srunx gpus --partition gpu

# Inspect partition / state / nodelist (native-sinfo parity)
uv run srunx sinfo --partition gpu
```

#### Clusters
- `uv run srunx cluster add myserver --hostname dgx.example.com --username researcher`
- `uv run srunx sbatch --cluster myserver --job-name remote_training train.sh`

#### Workflows
- `uv run srunx flow run workflow.yaml`

## Architecture Overview

### Current Modular Structure
6-layer architecture: `interfaces → runtime / slurm / observability / integrations → domain → common`.

```
src/srunx/
├── __init__.py, _version.py, py.typed
├── callbacks.py       # Callback base class + NotificationWatchCallback (SlackCallback lives under observability)
├── utils.py           # get_job_status + job_status_msg
│
├── common/            # Shared infrastructure
│   ├── config.py      # TOML config: file schemas, Settings (layered merge + sources), cluster resolution, mounts
│   ├── paths.py       # XDG config / state / project paths + project discovery
│   ├── exceptions.py  # WorkflowError / TransportError / JobNotFoundError / ...
│   ├── logging.py     # configure_{cli,workflow}_logging + get_logger
│   └── _version.py    # hatch-vcs auto-generated
│
├── domain/            # Canonical models (Pydantic v2)
│   ├── job_ids.py     # String job ids: normalize_job_id / base_job_id / array_task
│   ├── jobs.py        # BaseJob / Job / ShellJob / JobResource / JobEnvironment / JobStatus / JobType / RunnableJobType / ContainerResource / DependencyType / JobDependency
│   └── workflow.py    # Workflow
│
├── runtime/           # Execution layer (no I/O primitives; sits above slurm/observability)
│   ├── lifecycle.py   # JobLifecycleSink / CompositeSink / NoOpSink
│   ├── rendering.py   # render_job_script + render_shell_job_script + SubmissionRenderContext + normalize_job_for_submission
│   ├── sbatch/        # Framework-free sbatch planning/submission shared by CLI and MCP (request, options, resolve, plan, snapshot, submit, errors)
│   ├── submission_plan.py  # plan_sbatch_submission / collect_touched_mounts / translate_local_to_remote / resolve_mount_for_path
│   ├── templates.py   # Template registry + get_template_path / list_templates / get_template_info
│   ├── _jinja/        # base.slurm.jinja
│   ├── security/      # mount_paths + python_args guards
│   ├── sweep/         # SweepSpec / SweepOrchestrator / aggregator / reconciler / state_service / expand
│   └── workflow/      # WorkflowRunner (+ submit_in_context) + loader / safe_eval / transitions; control (RunControl) / cancel (shared cancel service) / run_lock / run_context (recorded target) / background (BackgroundRunRegistry) / mounts / prep
│
├── slurm/             # SLURM wrappers (local + SSH)
│   ├── local.py       # LocalClient + Slurm wrapper + submit_job/retrieve_job/cancel_job
│   ├── ssh.py         # SlurmSSHAdapter
│   ├── ssh_executor.py # SlurmSSHExecutorPool
│   ├── protocols.py   # Client / JobOperations / WorkflowJobExecutor / JobSnapshot / LogChunk
│   ├── parsing.py     # GPU_TRES_RE, parse_slurm_datetime, parse_slurm_duration
│   ├── array_state.py # Array parent-state aggregation (task + range rows)
│   ├── accounting.py  # sacct wrapper rows
│   ├── state_query.py # Batched squeue-then-sacct job states (history refresh)
│   ├── logs.py        # The one log lookup + reader for CLI / Web / MCP / workflows: resolve_log_paths (scontrol → squeue → sacct → WorkDir → file-name search), read_log, read_job_logs, job_log_details
│   ├── waits.py       # wait_for_terminal (shared by MCP wait tools)
│   ├── monitor.py     # Workflow monitors' end rule: EndWatch (squeue first, #299), poll_until_terminal, end_status
│   ├── scancel.py     # Multi-id `scancel -v` argv (owner-limited filters) + per-id outcome classification (cancel_many) + raise_unless_cancelled (single-id cancel)
│   ├── queue_filters.py, partitions.py
│   └── states.py      # SLURM state normalisation
│
├── transport/         # Cluster → transport resolver (scheduler key `local` / `ssh:<cluster>`)
│   └── registry.py    # TransportHandle / resolve_transport / _build_ssh_handle
│
├── observability/     # Monitoring + notifications + state persistence
│   ├── recorder.py    # DBRecorderSink
│   ├── callbacks.py   # CallbackSink (adapts Callback → JobLifecycleSink)
│   ├── monitoring/    # Job/resource monitoring + pollers + scheduled reports
│   │   ├── base.py, job_monitor.py, resource_monitor.py, resource_source.py, scheduler.py, types.py
│   │   └── pollers/   # supervisor, active_watch_poller, delivery_poller, resource_snapshotter, reload_guard
│   ├── notifications/ # Notification domain (Slack + future channels)
│   │   ├── sanitize.py, presets.py, service.py, legacy_slack.py, formatting.py
│   │   └── adapters/  # DeliveryAdapter + SlackWebhookAdapter + registry
│   └── storage/       # SQLite persistence at <state_dir>/srunx.db
│       ├── connection.py, migrations.py, models.py, cli_helpers.py
│       └── repositories/  # JobRepository, DeliveryRepository, EndpointRepository, ...
│
├── containers/        # Container runtime adapters (ContainerRuntime / PyxisRuntime / ApptainerRuntime / LaunchSpec)
├── ssh/               # SSH connection (ServerProfile view of a cluster) + SSHSlurmClient + ProxyJump
│   ├── core/          # client.py, slurm.py, connection.py, proxy_client.py, file_manager.py, config.py, ssh_config.py
│   ├── cli/           # secret_impl (backs `srunx cluster secret`)
│   └── helpers/       # proxy_helper
├── sync/              # rsync client + per-mount lock + owner_marker + hash_verify + approval (first-sync target approval)
├── snapshot/          # per-commit read-only git snapshots (local_git, lease, remote scripts, service) + prune (inventory scripts, job_states, pure prune.decide); integrations layer
│
├── cli/               # Typer CLI surface
│   ├── main.py        # Thin Typer root (app, flow_app, sub-app registration)
│   ├── watch.py       # watch app (jobs / resources / cluster)
│   ├── workflow.py    # flow run executor (_execute_workflow)
│   ├── commands/      # Per-command-group modules: jobs (sbatch/squeue/scancel/sinfo/gpus/tail), reports (history), cluster, config, templates, snapshot, ui
│   └── _helpers/      # debug_callback, sbatch_helpers, notification_setup, transport_options
│
├── mcp/               # MCP server for AI agent integration (app.py singleton + blocking_tool, transport.py, helpers.py, tools/{jobs,history,resources,workflows,workflow_runs,sync,snapshots,config,templates,notifications}.py)
│
└── web/               # FastAPI + React web UI
    ├── app.py, config.py, deps.py, sync_utils.py, serializers.py
    ├── routers/       # workflows, jobs, runs, resources, endpoints, deliveries, subscriptions, watches, templates, sweep_runs, files, config, history
    ├── schemas/       # Pydantic request/response DTOs (workflows, ...)
    ├── services/      # Business logic extracted from routers (workflow_{storage,validation,run_query,run_cancellation,submission}, sweep_submission, _submission_common)
    └── frontend/      # React SPA (components, hooks, pages, lib)
```

### Template System
- Enhanced Jinja2 templates with conditional resource allocation
- `base.slurm.jinja`: Full-featured template with all options; inter-job values are resolved at workflow load time via `exports` / `deps` (no runtime env-file wiring in the template)
- Automatic environment setup integration

### Workflow Definition
Enhanced YAML workflow format with variables and exports:
```yaml
name: ml_pipeline
args:
  base_dir: /data/experiments
  model_name: resnet50

jobs:
  - name: preprocess
    command: ["python", "preprocess.py", "--output", "{{ base_dir }}/data"]
    exports:
      data_path: "{{ base_dir }}/data/processed"
    nodes: 1

  - name: train
    command: ["python", "train.py", "--data", "{{ deps.preprocess.data_path }}"]
    depends_on: [preprocess]
    exports:
      model_path: "{{ base_dir }}/models/best.pt"
    gpus_per_node: 1
    conda: ml_env
    memory_per_node: "32GB"
    time_limit: "4:00:00"

  - name: evaluate
    command: ["python", "evaluate.py", "--model", "{{ deps.train.model_path }}"]
    depends_on: [train]
```

#### Workflow Variables (`args`)
- Defined at workflow level, expanded into job fields via Jinja2 (`{{ var_name }}`) at workflow load time
- Supports `python:` prefix for dynamic evaluation (CLI only, rejected from web API for security)
- Variables can reference each other with automatic dependency resolution

#### Inter-Job Exports (Load-Time)
- Jobs declare static `exports` (dict of KEY=value) — string literals expanded with workflow `args` at load time
- Downstream jobs reference parent values as `{{ deps.<parent_name>.<key> }}`; Jinja (with `StrictUndefined`) substitutes literals into the child's fields at workflow load time, before any job is submitted
- `deps.X` is only populated for names listed in the child's `depends_on`; referencing a non-dep or a missing key fails the workflow at load time
- No runtime env-file mechanism: `$SRUNX_OUTPUTS`, `$SRUNX_OUTPUTS_DIR`, and dynamic `echo "key=value" >> $SRUNX_OUTPUTS` writes are gone
- Values that can only be computed at runtime are out of scope — pass them explicitly (e.g. `--out-file /shared/path/result.json`) or make the path deterministic from `args`

### Parameter Sweeps

srunx supports matrix parameter sweeps for running the same workflow with
different parameter combinations without copying YAML. A sweep expands the
matrix into N workflow_runs (cells) that execute independently, each with
its own materialized sbatch. Sweeps are usable from CLI, Web API, and MCP.

Minimal sweep YAML:

```yaml
name: train
args:
  lr: 0.01
  seed: 1
  dataset: cifar10

sweep:
  matrix:
    lr: [0.001, 0.01, 0.1]
    seed: [1, 2, 3]
  fail_fast: false       # default
  max_parallel: 4        # required

jobs:
  - name: train
    command: ["python", "train.py", "--lr", "{{ lr }}", "--seed", "{{ seed }}"]
    gpus_per_node: 1
```

CLI invocations:

```bash
# YAML-declared sweep
srunx flow run train.yaml

# Ad-hoc sweep (CLI overrides/augments YAML)
srunx flow run --sweep lr=0.001,0.01,0.1 --max-parallel 2 train.yaml

# Single-arg override (no sweep)
srunx flow run --arg dataset=imagenet train.yaml

# Dry-run preview (prints cell args without submitting)
srunx flow run --sweep lr=0.001,0.01 --max-parallel 2 --dry-run train.yaml
```

Cancelling a sweep: the first Ctrl+C in `srunx flow run` only drains the
pending cells (cells already running finish and their jobs keep running); a
second Ctrl+C aborts the CLI. An MCP (`cancel_workflow_run`) or Web cancel also
stops the running cells and `scancel`s their jobs.

Constraints:

- `max_parallel` is required (YAML or `--max-parallel`; Web API defaults to 4).
- Matrix values must be scalar (str/int/float/bool); nested structures rejected.
- Cell count capped at 1000 (safety valve; SLURM MaxSubmitJobs is typically ~4096).
- `fail_fast` defaults to false; one cell failing does not abort peers.
- Web UI + MCP sweep submissions can route through the configured SSH adapter
  via a per-sweep `SlurmSSHExecutorPool` (sized by `executor_pool_size`,
  at most 32 sessions); the pool is closed when the orchestrator returns.
  A job holds a pooled session only for each remote operation (`sbatch`,
  one status poll, `scancel`, a log read), not while it waits between
  polls, so a sweep with more running jobs than sessions only queues
  briefly (#269). A poll that finds no free session within the 30 s lease
  timeout is skipped (the job keeps running and is polled again).
  MCP tools always take an explicit `cluster` argument — MCP never reads
  `$SRUNX_CLUSTER`, the project's `cluster`, or `default_cluster`. The
  orchestrator's default `executor_factory=None` preserves local-SLURM
  behaviour bit-for-bit.
- MCP `run_workflow(cluster=..., project=..., mount=...)` applies the same
  ShellJob script-root guard as the Web sweep path (paths outside every
  project mount's `local` root are rejected before render), so the MCP and
  Web security surfaces match. `mount` requires an SSH `cluster` and the
  `project` whose mounts it names.
- MCP-originated sweep cells record `workflow_runs.triggered_by='mcp'`
  (V4 migration widened the CHECK allowlist); parent
  `sweep_runs.submission_source` is `'mcp'` for the same sweep so cell
  and parent origins always agree.

DB schema (V3 migration): `sweep_runs` table + `workflow_runs.sweep_run_id`
FK + widened `events.kind` / `watches.kind` CHECK allowlist. V4 migration
widens `workflow_runs.triggered_by` CHECK to admit `'mcp'` alongside
`'cli'`/`'web'`/`'schedule'`. V7 (`v7_jobs_job_id_text`) rebuilds `jobs` with
`job_id TEXT` (existing integer ids convert to their decimal strings; row
PKs, FKs, `UNIQUE(scheduler_key, job_id)` and the AUTOINCREMENT mark are kept;
transactional, safe under concurrent migration). Each cell has a
per-cell `workflow_runs` row and inherits the parent's `sweep_run_id`. The
parent `sweep_runs` row tracks aggregate counters (cells_pending /
cells_running / cells_completed / cells_failed / cells_cancelled) that the
`WorkflowRunStateService` updates atomically on every cell transition.

Notifications for sweeps: only the parent `sweep_run` gets a
watch+subscription (if `--endpoint` is provided); cells do not produce
individual Slack messages — a single `sweep_run.status_changed` event fires
at first-cell-start and at final terminal.

### Notification + State Persistence (new in 2026-Q2)

srunx stores durable state in a SQLite DB at
**`<state_dir>/srunx.db`** — `$XDG_STATE_HOME/srunx/srunx.db` (default
`~/.local/state/srunx/srunx.db`), or under the user config's `state_dir` when
set (e.g. to keep it off an NFS home). See `get_db_path()` in
`src/srunx/observability/storage/connection.py`. Schema lives in
`src/srunx/observability/storage/migrations.py`.

Tables (abbreviated):
- `jobs` — every SLURM submission, annotated with `submission_source` (`cli` / `web` / `workflow`) and `workflow_run_id`.
- `workflow_runs` + `workflow_run_jobs` — Web UI workflow runs, replacing the former in-memory `RunRegistry`.
- `job_state_transitions` — single source of truth for observed state changes, fed by `ActiveWatchPoller` and the `srunx history` / MCP `job_history` refresh (`source='poller'`, both observations made by asking the scheduler) and `JobMonitor` (`source='cli_monitor'`).
- `resource_snapshots` — periodic GPU/node stats; `gpu_utilization` is a STORED generated column (NULL when `gpus_total=0`).
- `endpoints` + `watches` + `subscriptions` + `events` + `deliveries` — the notification 5-concept outbox. `events` has a UNIQUE `(kind, source_ref, payload_hash)` dedup index; `deliveries` has UNIQUE `(endpoint_id, idempotency_key)`. `deliveries` uses a SELECT-then-UPDATE claim pattern inside `BEGIN IMMEDIATE` (stock Python `sqlite3` lacks `UPDATE ... LIMIT RETURNING`).

Background pollers (lifespan tasks managed by `PollerSupervisor`):
- `ActiveWatchPoller` (producer) — polls SLURM every 15 s, writes `job_state_transitions`, `jobs` status, `events`, and fan-outs into `deliveries`. It asks the clients' `query_states` (`queue_by_ids` for a client without it), which uses the `history` refresh's rule for a lagging accounting DB (#297): a watched job `squeue` no longer lists while `sacct` still calls it unfinished is answered `UNKNOWN`, so the poller writes and sends nothing for it until accounting records the end (it skips `UNKNOWN`). The rule needs an answer from `squeue` (exit 0, or `Invalid job id` when asked for one id; over SSH also its marker line). In a cycle where `squeue` did not answer, every `sacct` answer is skipped, terminal ones too (a requeued job's accounting record can still show the finished run, #299), with one warning per cluster naming the jobs; `scontrol`'s answers (the controller's) still count. On a cluster that denies `squeue` to the user (`SchedulerCommandDeniedError`) `squeue` never answers, so there the poller uses `sacct`'s answers as they are (it never resubmits), warning once per cluster for the poller's lifetime; over SSH a `sacct` or `scontrol` transport error after the denial becomes `accounting_error` (no states this cycle) instead of hiding the denial. The poller's `squeue` does not use `--local`; it also runs with `2>&1`.
- `DeliveryPoller` (consumer) — claims `pending` deliveries every 10 s, sends via `SlackWebhookAdapter` (or future channels), handles retry/abandon with exponential backoff (base 10 s, cap 1 h, max 5 attempts).
- `ResourceSnapshotter` — every 5 min, writes one `resource_snapshots` row.

All pollers are crash-resilient via a lease mechanism (`leased_until`, `worker_id`) and a `reclaim_expired_leases()` sweep at the start of every `DeliveryPoller` cycle.

**Environment variables** that affect poller startup:
- `SRUNX_DISABLE_POLLER=1` — disable ALL pollers (also applied automatically in `uvicorn --reload` dev mode).
- `SRUNX_DISABLE_ACTIVE_WATCH_POLLER=1` — skip the SLURM → events producer.
- `SRUNX_DISABLE_DELIVERY_POLLER=1` — skip the outbox consumer.
- `SRUNX_DISABLE_RESOURCE_SNAPSHOTTER=1` — skip resource time-series capture.
- `UVICORN_RELOAD` — anything truthy enables dev-mode reload detection in `pollers.reload_guard`.

Notification settings UI lives in `Settings → Notifications`; Phase 1 supports endpoint CRUD for `slack_webhook` only. Webhook URL validation (both UI and backend): `^https://hooks\.slack\.com/services/[A-Za-z0-9_-]+/[A-Za-z0-9_-]+/[A-Za-z0-9_-]+$`.

## Dependencies
- **Jinja2**: Template rendering
- **Pydantic**: Data validation and serialization
- **Loguru**: Structured logging
- **PyYAML**: YAML parsing
- **Rich**: Terminal UI and tables
- **slack-sdk**: Slack notifications

## Code Quality and Linting

### Quality Checks
- `uv run mypy .` - Type checking with mypy
- `uv run ruff check .` - Code linting
- `uv run ruff format .` - Code formatting

### Pre-commit Quality Checks
Always run these before committing:
```bash
uv run pytest && uv run mypy . && uv run ruff check .
```

# important-instruction-reminders
Do what has been asked; nothing more, nothing less.
NEVER create files unless they're absolutely necessary for achieving your goal.
ALWAYS prefer editing an existing file to creating a new one.
NEVER proactively create documentation files (*.md) or README files. Only create documentation files if explicitly requested by the User.

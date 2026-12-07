/* ── Job status ───────────────────────────────── */

export type JobStatus =
  | "UNKNOWN"
  | "PENDING"
  | "RUNNING"
  | "COMPLETED"
  | "FAILED"
  | "CANCELLED"
  | "TIMEOUT";

/* ── Resource / Environment sub-types ────────── */

export type JobResources = {
  nodes?: number;
  gpus_per_node?: number;
  memory_per_node?: string;
  time_limit?: string;
  partition?: string;
};

export type JobEnvironment = {
  conda?: string;
  venv?: string;
};

/* ── Job types ────────────────────────────────── */

export type CommandJob = {
  name: string;
  job_id?: string;
  status: JobStatus;
  depends_on?: string[];
  command: string[];
  resources: JobResources;
  environment?: JobEnvironment;
  // Live-job fields surfaced by the list API (squeue / sacct). Not
  // present on YAML-defined Jobs; optional so the same type covers both.
  user?: string | null;
  elapsed_time?: string;
};

export type ShellJob = {
  name: string;
  job_id?: string;
  status: JobStatus;
  depends_on?: string[];
  script_path: string;
  resources: JobResources;
  environment?: JobEnvironment;
};

export type RunnableJob = CommandJob | ShellJob;

/* ── Workflow ─────────────────────────────────── */

export type Workflow = {
  name: string;
  /** YAML-declared ``args`` — values are whatever YAML parsed to
   *  (string / number / boolean / null), mirroring the backend's
   *  ``Record[str, Any]`` wire shape. Consumers must coerce to string
   *  before string-only operations. */
  args?: Record<string, unknown>;
  jobs: RunnableJob[];
  default_project?: string | null;
};

/* ── Workflow run ─────────────────────────────── */

export type WorkflowRunStatus =
  "pending" | "running" | "completed" | "failed" | "cancelled";

export type WorkflowRun = {
  id: string;
  workflow_name: string;
  started_at: string;
  completed_at: string | null;
  status: WorkflowRunStatus;
  job_ids: Record<string, string>;
  job_statuses: Record<string, string>;
  error: string | null;
  sweep_run_id?: number | null;
};

/* ── Sweep runs ───────────────────────────────── */

export type SweepStatus =
  "pending" | "running" | "draining" | "completed" | "failed" | "cancelled";

export type SweepSubmissionSource = "cli" | "web" | "mcp";

export type SweepRun = {
  id: number;
  name: string;
  workflow_yaml_path: string | null;
  status: SweepStatus;
  matrix: Record<string, unknown[]>;
  args: Record<string, unknown> | null;
  fail_fast: boolean;
  max_parallel: number;
  cell_count: number;
  cells_pending: number;
  cells_running: number;
  cells_completed: number;
  cells_failed: number;
  cells_cancelled: number;
  submission_source: SweepSubmissionSource;
  started_at: string;
  completed_at: string | null;
  cancel_requested_at: string | null;
  error: string | null;
};

export type SweepSpec = {
  matrix: Record<string, unknown[]>;
  fail_fast: boolean;
  max_parallel: number;
};

/**
 * Row returned by ``GET /api/sweep_runs/{id}/cells``. Note this is a
 * slimmer projection than :type:`WorkflowRun` — the backend only
 * surfaces the fields needed to build the per-cell table on the Sweep
 * detail page. For drill-down navigation we use ``id`` to route to the
 * existing workflow-run detail experience.
 */
export type SweepCellRow = {
  id: number;
  workflow_name: string;
  status: WorkflowRunStatus;
  started_at: string | null;
  completed_at: string | null;
  args: Record<string, unknown> | null;
  error: string | null;
  triggered_by: string | null;
};

/* ── Resource snapshot ────────────────────────── */

export type ResourceSnapshot = {
  partition: string | null;
  gpus_available: number;
  gpus_in_use: number;
  total_gpus: number;
  gpu_utilization: number;
  has_available_gpus: boolean;
  nodes_total: number;
  nodes_idle: number;
  nodes_down: number;
};

/* ── History stats ────────────────────────────── */

export type HistoryStats = {
  completed: number;
};

/* ── Log data ─────────────────────────────────── */

export type LogData = {
  stdout: string;
  stderr: string;
  stdout_offset: number;
  stderr_offset: number;
};

/* ── Builder-specific types for DAG construction ─ */

export type ContainerRuntime = "pyxis" | "apptainer" | "singularity";

export type JobTemplate = string;

export type BuilderContainer = {
  runtime: ContainerRuntime;
  image: string;
  mounts: string; // comma-separated, split on save
  workdir: string;
  // Apptainer/Singularity-specific
  nv: boolean;
  rocm: boolean;
  cleanenv: boolean;
  fakeroot: boolean;
  writable_tmpfs: boolean;
  overlay: string;
  env: string; // "KEY=VAL" per line, parsed on save
};

export type BuilderJob = {
  id: string;
  name: string;
  command: string;
  template: JobTemplate;
  // Resources
  nodes: number | null;
  gpus_per_node: number | null;
  ntasks_per_node: number | null;
  cpus_per_task: number | null;
  memory_per_node: string | null;
  time_limit: string | null;
  partition: string | null;
  nodelist: string | null;
  // Environment
  conda: string | null;
  venv: string | null;
  container: BuilderContainer | null;
  env_vars: string; // "KEY=VAL" per line, parsed on save
  exports: string; // "KEY=value" per line, parsed on save
  // Job-level
  work_dir: string | null;
  log_dir: string | null;
  retry: number | null;
  retry_delay: number | null;
  // Advanced
  srun_args: string | null;
  launch_prefix: string | null;
};

export type DependencyType = "afterok" | "after" | "afterany" | "afternotok";

/* ── File browser types ──────────────────── */

export type Mount = {
  name: string;
  remote: string; // remote path prefix
};

export type FileEntryType = "file" | "directory" | "symlink";

export type FileEntry = {
  name: string;
  type: FileEntryType;
  size?: number;
  accessible?: boolean; // for symlinks
  target_kind?: "file" | "directory"; // for symlinks
};

export type BrowseResult = {
  entries: FileEntry[];
  remote_prefix: string;
  mount_name: string;
};

export type SyncResult = {
  status: string;
  mount: string;
};

export type MountConfig = {
  name: string;
  local: string;
  remote: string;
  exclude_patterns?: string[];
  sync: boolean;
};

/* ── Config types ────────────────────────────── */

export type ContainerConfig = {
  image: string;
  runtime?: string;
  mounts?: string[];
  workdir?: string;
};

export type ResourceDefaultsConfig = {
  nodes: number;
  gpus_per_node: number;
  ntasks_per_node: number;
  cpus_per_task: number;
  memory_per_node: string | null;
  time_limit: string | null;
  nodelist: string | null;
  partition: string | null;
};

export type EnvironmentDefaultsConfig = {
  conda: string | null;
  venv: string | null;
  container: ContainerConfig | null;
  env_vars: Record<string, string>;
};

export type SyncDefaultsConfig = {
  auto: boolean;
  lock_timeout_seconds: number;
  warn_dirty: boolean;
  require_clean: boolean;
  owner_check: boolean;
  verify_remote_hash: boolean;
  gitignore: boolean;
};

export type SrunxConfig = {
  resources: ResourceDefaultsConfig;
  environment: EnvironmentDefaultsConfig;
  notifications: NotificationConfig;
  sync: SyncDefaultsConfig;
  log_dir: string;
  work_dir: string | null;
};

export type NotificationConfig = {
  default_endpoint_name?: string | null;
  default_preset?: string;
};

/* ── Notification endpoints / subscriptions / deliveries ─── */

export type EndpointKind =
  "slack_webhook" | "generic_webhook" | "email" | "slack_bot";

export type Endpoint = {
  id: number;
  kind: EndpointKind;
  name: string;
  config: Record<string, unknown>;
  created_at: string;
  disabled_at: string | null;
};

export type NotificationPreset =
  "terminal" | "running_and_terminal" | "all" | "digest";

export type Subscription = {
  id: number;
  watch_id: number;
  endpoint_id: number;
  preset: NotificationPreset;
  created_at: string;
};

export type WatchKind =
  "job" | "workflow_run" | "resource_threshold" | "scheduled_report";

export type Watch = {
  id: number;
  kind: WatchKind;
  target_ref: string;
  filter: Record<string, unknown> | null;
  created_at: string;
  closed_at: string | null;
};

export type DeliveryStatus = "pending" | "sending" | "delivered" | "abandoned";

export type Delivery = {
  id: number;
  event_id: number;
  subscription_id: number;
  endpoint_id: number;
  idempotency_key: string;
  status: DeliveryStatus;
  attempt_count: number;
  next_attempt_at: string;
  leased_until: string | null;
  worker_id: string | null;
  last_error: string | null;
  delivered_at: string | null;
  created_at: string;
};

export type ConfigPathInfo = {
  path: string;
  exists: boolean;
  source: "system" | "user" | "project" | "state";
};

/* ── Clusters / projects ─────────────────────── */

export type ClusterTransport = "local" | "ssh";

export type ClusterInfo = {
  name: string;
  transport: ClusterTransport;
  host?: string | null;
  hostname?: string | null;
  username?: string | null;
  key_filename?: string | null;
  port: number;
  proxy_jump?: string | null;
  description?: string | null;
  snapshot_root?: string | null;
};

export type ClusterList = {
  default: string | null;
  clusters: ClusterInfo[];
};

export type ClusterTestResult = {
  ok: boolean;
  transport: ClusterTransport;
  detail: string;
  home?: string | null;
};

/* ── Environment variable info ──────────────── */

export type EnvVarInfo = {
  name: string;
  value: string;
  description: string;
};

/* ── Projects ─────────────────────────────────── */

export type ProjectInfo = {
  name: string;
  root: string;
  config_path: string;
  cluster: string | null;
};

export type ProjectMount = {
  name: string;
  local: string;
  remote: string;
  sync: boolean;
  exclude: string[];
};

export type ProjectDetail = ProjectInfo & {
  mounts: Record<string, ProjectMount[]>;
};

/* ── Layered config ──────────────────────────── */

export type EffectiveConfig = {
  cluster: string | null;
  project: string | null;
  project_root: string | null;
  values: SrunxConfig;
  /** Dotted key → "<file> [clusters.x]"; absent keys are built-in defaults. */
  sources: Record<string, string>;
};

export type ConfigScope = "user" | "project";

export type ConfigFile = {
  scope: ConfigScope;
  path: string;
  exists: boolean;
  version: string;
  data: Record<string, unknown>;
};

export type ConfigFilePatch = {
  scope: ConfigScope;
  version?: string;
  set?: Record<string, unknown>;
  delete?: string[];
  unset?: string[];
};

/* ── Workflow run options ────────────────────── */

export type WorkflowRunOptions = {
  from_job?: string;
  to_job?: string;
  single_job?: string;
  dry_run?: boolean;
  // Notification subscription wiring (P3-7). When ``notify`` is true
  // and ``endpoint_id`` resolves to an enabled endpoint, the workflow
  // run's auto-created watch is paired with a subscription.
  notify?: boolean;
  endpoint_id?: number | null;
  preset?: string;
  // Sweep wiring (Phase G / I). ``args_override`` expands the
  // workflow-level ``args`` before Jinja rendering, and ``sweep``
  // switches the request onto the SweepOrchestrator path. Both are
  // optional and omitted by the legacy (non-sweep) UX.
  args_override?: Record<string, unknown>;
  sweep?: SweepSpec | null;
};

export type SweepRunStartedResponse = {
  sweep_run_id: number;
  status: SweepStatus;
  cell_count: number;
};

export type DryRunJobInfo = {
  name: string;
  script: string;
  depends_on: string[];
  resources: Record<string, unknown>;
};

export type DryRunResult = {
  dry_run: true;
  jobs: DryRunJobInfo[];
  execution_order: string[];
};

/* ── Templates ──────────────────────────────── */

export type TemplateListItem = {
  name: string;
  description: string;
  use_case: string;
  user_defined?: boolean;
};

export type TemplateDetail = {
  name: string;
  description: string;
  use_case: string;
  content: string;
};

export type TemplateCreateRequest = {
  name: string;
  description: string;
  use_case: string;
  content: string;
};

export type TemplateUpdateRequest = {
  description?: string;
  use_case?: string;
  content?: string;
};

/* ── Script preview ─────────────────────────── */

export type ScriptPreviewRequest = {
  name?: string;
  command: string[];
  resources?: Record<string, string | number | null>;
  environment?: Record<string, string | Record<string, unknown> | null>;
  work_dir?: string;
  log_dir?: string;
  template_name?: string;
};

export type ScriptPreviewResponse = {
  script: string;
  template_used: string;
};

/* ── Workflow create request ─────────────────── */

export type WorkflowCreateRequest = {
  name: string;
  args?: Record<string, string>;
  default_project?: string | null;
  overwrite?: boolean;
  jobs: Array<{
    name: string;
    command: string[];
    depends_on: string[];
    template?: string;
    exports?: Record<string, string>;
    resources?: {
      nodes?: number;
      gpus_per_node?: number;
      ntasks_per_node?: number;
      cpus_per_task?: number;
      memory_per_node?: string;
      time_limit?: string;
      partition?: string;
      nodelist?: string;
    };
    environment?: {
      conda?: string;
      venv?: string;
      container?: {
        runtime: string;
        image: string;
        mounts?: string[];
        workdir?: string;
        nv?: boolean;
        rocm?: boolean;
        cleanenv?: boolean;
        fakeroot?: boolean;
        writable_tmpfs?: boolean;
        overlay?: string;
        env?: Record<string, string>;
      };
      env_vars?: Record<string, string>;
    };
    work_dir?: string;
    log_dir?: string;
    retry?: number;
    retry_delay?: number;
    srun_args?: string;
    launch_prefix?: string;
  }>;
};

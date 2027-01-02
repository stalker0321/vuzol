"""Typed process settings and enforceable operational defaults."""

from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ConcurrencyLimits(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    control: int = Field(default=2, ge=1, le=100)
    light: int = Field(default=2, ge=1, le=100)
    heavy: int = Field(default=1, ge=1, le=10)
    privileged: int = Field(default=1, ge=1, le=10)


class DiskPressureSettings(BaseModel):
    """Low-watermark gate for **new heavy** work only (S10-3a).

    ``min_free_bytes=0`` (default) disables the gate — compatible with prior
    behavior. When positive, free space on each measured path must be >= the
    threshold. Empty ``paths`` means measure ``worktree_root`` and
    ``artifact_root`` from process settings at evaluation time.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    min_free_bytes: int = Field(default=0, ge=0, le=100_000_000_000_000)
    paths: tuple[Path, ...] = ()

    @field_validator("paths")
    @classmethod
    def require_absolute_paths(cls, value: tuple[Path, ...]) -> tuple[Path, ...]:
        for path in value:
            if not path.is_absolute():
                raise ValueError("disk pressure paths must be absolute when configured")
        return value


class OpenCodeSnapshotBinding(BaseModel):
    """Usage-only transport; never changes execution profile revisions."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    account_id: str = Field(pattern=r"^[a-z][a-z0-9_-]*$", max_length=100)
    scope_id: str = Field(min_length=1, max_length=160)
    path: Path

    @field_validator("path")
    @classmethod
    def absolute_path(cls, value: Path) -> Path:
        if not value.is_absolute():
            raise ValueError("usage snapshot path must be absolute")
        return value


class SubscriptionLimitSettings(BaseModel):
    """Grok dashboard limit source (S1d wiring; default preserves legacy host collect).

    ``source=legacy`` ignores ``snapshot_file`` (S1c API). ``snapshot_required``
    needs an absolute configured path; the file need not exist at process start
    (exporter may publish later). No isolation claim while default is legacy.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    source: Literal["legacy", "snapshot_required"] = "legacy"
    snapshot_file: Path | None = None
    snapshot_max_age_seconds: int = Field(default=900, ge=1, le=86_400)
    opencode_snapshots: tuple[OpenCodeSnapshotBinding, ...] = ()
    # Owner 2026-11-25: every account's snapshot under <root>/<account_id>/usage.json.
    opencode_usage_root: Path | None = None

    @field_validator("opencode_snapshots")
    @classmethod
    def unique_meters(
        cls, value: tuple[OpenCodeSnapshotBinding, ...]
    ) -> tuple[OpenCodeSnapshotBinding, ...]:
        for field in ("account_id", "scope_id", "path"):
            if len({getattr(item, field) for item in value}) != len(value):
                raise ValueError("duplicate OpenCode snapshot binding")
        return value

    @model_validator(mode="after")
    def require_absolute_snapshot_when_required(self) -> "SubscriptionLimitSettings":
        if self.source != "snapshot_required":
            return self
        if self.snapshot_file is None:
            raise ValueError(
                "subscription_limits.snapshot_file is required when source is snapshot_required"
            )
        if not self.snapshot_file.is_absolute():
            raise ValueError(
                "subscription_limits.snapshot_file must be absolute "
                "when source is snapshot_required"
            )
        return self


class SecretIngressSettings(BaseModel):
    """Portable one-time web ingress for allowlisted deployment secrets."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    public_base_url: HttpUrl | None = None
    storage_root: Path = Path("/var/lib/vuzol-managed-secrets")
    allowed_names: tuple[str, ...] = ()
    ttl_seconds: int = Field(default=300, ge=60, le=3_600)
    maximum_secret_bytes: int = Field(default=16_384, ge=1, le=65_536)

    @field_validator("allowed_names")
    @classmethod
    def validate_names(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        import re

        if len(set(value)) != len(value) or any(
            re.fullmatch(r"[A-Z][A-Z0-9_]{0,99}", name) is None for name in value
        ):
            raise ValueError("secret ingress names must be unique uppercase identifiers")
        return value

    @model_validator(mode="after")
    def validate_enabled_configuration(self) -> "SecretIngressSettings":
        if not self.storage_root.is_absolute():
            raise ValueError("secret ingress storage_root must be absolute")
        if self.enabled and (self.public_base_url is None or not self.allowed_names):
            raise ValueError("enabled secret ingress requires public_base_url and allowed_names")
        return self


class CapabilityProvisioningSettings(BaseModel):
    """Default-off installation of reviewed, offline capability bundles."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    bundle_root: Path = Path("/etc/vuzol/capability-bundles")
    toolchain_root: Path = Path("/var/lib/vuzol/toolchains")
    download_cache_root: Path = Path("/var/lib/vuzol/capability-downloads")
    # Empty means every capability with a trusted, operator-staged manifest is
    # eligible. A non-empty tuple is an additional deployment allowlist.
    allowed_capabilities: tuple[str, ...] = ()
    maximum_bundle_bytes: int = Field(default=4_000_000_000, ge=1, le=20_000_000_000)
    maximum_files: int = Field(default=200_000, ge=1, le=1_000_000)
    # Static local node descriptor (WP03): identity, probe TTL and secret
    # references (never values).
    node_id: str = Field(default="local", pattern=r"^[a-z0-9][a-z0-9_-]{0,63}$")
    health_ttl_seconds: int = Field(default=900, ge=60, le=86_400)
    secret_refs: tuple[str, ...] = ()

    @field_validator("secret_refs")
    @classmethod
    def validate_secret_refs(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        import re

        if len(set(value)) != len(value) or any(
            re.fullmatch(r"(env|file):.+", item) is None for item in value
        ):
            raise ValueError("capability secret references must be env:/file: references")
        return value

    @field_validator("bundle_root", "toolchain_root", "download_cache_root")
    @classmethod
    def require_absolute_roots(cls, value: Path) -> Path:
        if not value.is_absolute():
            raise ValueError("capability provisioning roots must be absolute")
        return value

    @field_validator("allowed_capabilities")
    @classmethod
    def validate_capability_allowlist(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        import re

        if len(set(value)) != len(value) or any(
            re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", item) is None for item in value
        ):
            raise ValueError("capability provisioning allowlist contains an unsafe key")
        return value

    @model_validator(mode="after")
    def require_separate_roots(self) -> "CapabilityProvisioningSettings":
        roots = (
            self.bundle_root.resolve(),
            self.toolchain_root.resolve(),
            self.download_cache_root.resolve(),
        )
        for index, root in enumerate(roots):
            for other in roots[index + 1 :]:
                if root == other or root in other.parents or other in root.parents:
                    raise ValueError("capability storage roots must be separate")
        return self


class DependencyProvisioningSettings(BaseModel):
    """Default-off immutable project dependency environments."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    environment_root: Path = Path("/var/lib/vuzol/dependency-environments")
    maximum_environment_bytes: int = Field(default=5_000_000_000, ge=1, le=20_000_000_000)
    maximum_direct_dependencies: int = Field(default=200, ge=1, le=2_000)

    @field_validator("environment_root")
    @classmethod
    def require_absolute_root(cls, value: Path) -> Path:
        if not value.is_absolute():
            raise ValueError("dependency environment root must be absolute")
        return value


class RetentionDefaults(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    completed_worktree_days: int = Field(default=3, ge=1)
    failed_worktree_days: int = Field(default=14, ge=1)
    artifact_days: int = Field(default=14, ge=1)
    voice_days: int = Field(default=3, ge=1)
    # Encrypted invocation traces: by age, then the oldest first above the size.
    runtime_journal_days: int = Field(default=30, ge=3)
    runtime_journal_max_bytes: int = Field(default=400 * 1024 * 1024, ge=0)
    # Files set aside in artifacts/.quarantine, counted from the day they were moved there.
    quarantine_days: int = Field(default=60, ge=1)
    # Delivered outbox rows, deleted in short transactions of this many rows.
    delivered_outbox_days: int = Field(default=90, ge=30)
    delivered_outbox_batch_size: int = Field(default=1_000, ge=1, le=10_000)
    sweep_batch_size: int = Field(default=50, ge=1, le=1_000)
    sweep_lock_timeout_seconds: float = Field(default=5.0, ge=0.1, le=120.0)

    @model_validator(mode="after")
    def validate_worktree_retention_order(self) -> "RetentionDefaults":
        # Unresolved and failed/blocked work needs at least as long as successful work.
        if self.failed_worktree_days < self.completed_worktree_days:
            raise ValueError("failed worktree retention must not be shorter than completed")
        return self


class HardLimits(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    task_cost_units: float = Field(default=25, gt=0)
    task_input_tokens: int = Field(default=200_000, ge=1)
    task_output_tokens: int = Field(default=50_000, ge=1)
    step_cost_units: float = Field(default=10, gt=0)
    step_input_tokens: int = Field(default=100_000, ge=1)
    step_output_tokens: int = Field(default=25_000, ge=1)
    provider_call_input_tokens: int = Field(default=100_000, ge=1)
    # The project lead reads a whole goal (history, notebooks, state) every turn,
    # so its calls get a larger input ceiling, still capped by the model context.
    lead_call_input_tokens: int = Field(default=150_000, ge=1)
    provider_call_output_tokens: int = Field(default=25_000, ge=1)
    lead_jobs_nonterminal_per_goal: int = Field(default=2, ge=1, le=100)
    lead_jobs_total_per_goal: int = Field(default=10, ge=1, le=1000)
    lead_tool_rounds: int = Field(default=3, ge=0, le=10)
    lead_tool_calls_per_round: int = Field(default=4, ge=1, le=16)
    lead_tool_result_bytes: int = Field(default=8192, ge=128)
    lead_tool_total_bytes: int = Field(default=24576, ge=128)
    # Primary plus bounded fallbacks. Four leaves room for a provider-originated
    # cancellation followed by a quota-triggered account failover.
    provider_attempts: int = Field(default=6, ge=1, le=20)
    daily_cost_units: float = Field(default=100, gt=0)
    daily_quota_units: float = Field(default=100, gt=0)
    # Cumulative task/step token totals and estimated cost_units.
    # ``hard`` is the migration default: historical numbers have no recorded
    # origin, so this build does not grant extra spend. ``soft`` records the
    # overrun and continues, including required review. Production stays on
    # ``hard`` until the owner switches it.
    usage_total_enforcement: Literal["soft", "hard"] = "hard"
    estimated_cost_enforcement: Literal["soft", "hard"] = "hard"
    # Owner money ceiling in cost units, across epochs, retries, and child
    # tasks. None adds no ceiling. Review allowance does not bypass it.
    # Unknown cost cannot certify it. Daily and package lifetime budgets
    # stay in force either way.
    explicit_money_cap_units: float | None = None
    artifact_bytes: int = Field(default=100_000_000, ge=1)
    # D3 admission counters (lead W4): enforced alongside caps, never instead
    # of them. 0 means unlimited (documented opt-out, not "no calls").
    max_work_attempts: int = Field(default=50, ge=0)
    max_provider_calls: int = Field(default=500, ge=0)
    max_replans: int = Field(default=10, ge=0)
    # D3 review suballocation pool per task (lead Q4): deductible allowance
    # inside the shared ledger. 0 disables the allowance (full caps apply).
    review_allowance_input_tokens: int = Field(default=10_000, ge=0)
    review_allowance_output_tokens: int = Field(default=10_000, ge=0)
    review_allowance_cost_units: float = Field(default=1.0, ge=0)

    @model_validator(mode="after")
    def validate_money_cap(self) -> "HardLimits":
        if self.explicit_money_cap_units is not None and self.explicit_money_cap_units <= 0:
            raise ValueError("explicit money cap must be positive")
        return self


class DatabaseSettings(BaseModel):
    """Bounded connection and migration controls; the DSN remains a secret reference."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    pool_size: int = Field(default=5, ge=1, le=50)
    max_overflow: int = Field(default=5, ge=0, le=50)
    pool_timeout_seconds: int = Field(default=30, ge=1, le=300)
    statement_timeout_ms: int = Field(default=30_000, ge=100, le=3_600_000)
    lock_timeout_ms: int = Field(default=5_000, ge=100, le=300_000)
    migration_advisory_lock_key: int = 8_946_527_031


class TelegramSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    max_text_chars: int = Field(default=16_000, ge=1, le=100_000)
    max_attachments: int = Field(default=10, ge=0, le=20)
    max_attachment_bytes: int = Field(default=25_000_000, ge=1)
    delivery_poll_interval_seconds: float = Field(default=1.0, ge=0.1, le=60)
    delivery_lease_seconds: int = Field(default=30, ge=5, le=600)
    delivery_max_attempts: int = Field(default=5, ge=1, le=20)
    delivery_retry_min_seconds: float = Field(default=1.0, ge=0.1, le=300)
    delivery_retry_max_seconds: float = Field(default=60.0, ge=0.1, le=3_600)
    orchestration_trace_enabled: bool = True
    orchestration_trace_sample_percent: int = Field(default=100, ge=0, le=100)
    orchestration_trace_always_include_anomalies: bool = True
    allowed_media_types: tuple[str, ...] = (
        "audio/ogg",
        "audio/mpeg",
        "image/jpeg",
        "image/png",
        "text/plain",
        "application/pdf",
    )

    @model_validator(mode="after")
    def validate_retry_bounds(self) -> "TelegramSettings":
        if self.delivery_retry_min_seconds > self.delivery_retry_max_seconds:
            raise ValueError("delivery retry minimum must not exceed maximum")
        return self


class InterpretationSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    structure_profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    manual_project_creation: bool = False
    fallback_profile_ids: tuple[str, ...] = ()
    # OpenCode Go routes a key to its workspace by this header; not a secret.
    opencode_org_ids: dict[str, str] = Field(default_factory=dict)
    # Web search for answers: Brave (key read per search) first, then SearXNG.
    brave_key_file: Path | None = None
    searxng_url: str | None = None
    transcription_profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    poll_interval_seconds: float = Field(default=1.0, ge=0.1, le=60)
    lease_seconds: int = Field(default=300, ge=10, le=3_600)
    max_attempts: int = Field(default=3, ge=1, le=10)
    retry_min_seconds: float = Field(default=2.0, ge=0.1, le=300)
    retry_max_seconds: float = Field(default=120.0, ge=0.1, le=3_600)
    provider_timeout_seconds: float = Field(default=30, ge=1, le=300)
    transcription_timeout_seconds: float = Field(default=120, ge=1, le=600)
    language_hint: str | None = Field(default="ru", max_length=20)
    # One term per line; read on every voice note, so edits apply without restart.
    transcription_keywords_file: Path | None = None
    automatic_execution_enabled: bool = False
    evaluation_report_file: Path | None = None

    @model_validator(mode="after")
    def validate_retry_bounds(self) -> "InterpretationSettings":
        if self.retry_min_seconds > self.retry_max_seconds:
            raise ValueError("interpretation retry minimum must not exceed maximum")
        if self.automatic_execution_enabled and self.evaluation_report_file is None:
            raise ValueError("automatic interpretation execution requires an evaluation report")
        longest_call = max(self.provider_timeout_seconds, self.transcription_timeout_seconds)
        if self.lease_seconds <= longest_call + 5:
            raise ValueError("interpretation lease must exceed provider timeouts")
        return self


class WorkflowSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    poll_interval_seconds: float = Field(default=1.0, ge=0.1, le=60)
    lease_seconds: int = Field(default=60, ge=15, le=3_600)
    heartbeat_seconds: int = Field(default=15, ge=1, le=1_200)
    shutdown_deadline_seconds: int = Field(default=30, ge=1, le=600)
    retry_min_seconds: float = Field(default=2.0, ge=0.1, le=300)
    retry_max_seconds: float = Field(default=120.0, ge=0.1, le=3_600)
    recovery_interval_seconds: float = Field(default=15.0, ge=1, le=600)
    recovery_batch_size: int = Field(default=100, ge=1, le=1_000)
    claim_candidate_limit: int = Field(default=20, ge=1, le=100)
    # WP04 recovery bounds are policy, not magic constants (invariant 48).
    max_step_repairs: int = Field(default=3, ge=1, le=20)
    max_task_repairs: int = Field(default=6, ge=1, le=50)
    max_backpressure_waits: int = Field(default=5, ge=1, le=50)
    recovery_deadline_seconds: int = Field(default=3_600, ge=60, le=86_400)
    # D6 Q2 kill switch: when True, the workflow dispatcher defers (never
    # dead-letters) new dispatches. In-flight uncertain effects keep flowing
    # to reconciliation; unfinished runs are never marked completed by it.
    dispatch_freeze: bool = Field(default=False)

    @model_validator(mode="after")
    def validate_timing(self) -> "WorkflowSettings":
        if self.heartbeat_seconds * 3 >= self.lease_seconds:
            raise ValueError("workflow heartbeat must be less than one third of lease")
        if self.retry_min_seconds > self.retry_max_seconds:
            raise ValueError("workflow retry minimum must not exceed maximum")
        if self.max_step_repairs > self.max_task_repairs:
            raise ValueError("per-step repair cap must not exceed the task repair cap")
        return self


class ExecutionNode(BaseModel):
    """Another machine's rootless Docker, reached through a socket forwarded to this host.

    Empty `execution.nodes` keeps every sandbox here. Nodes run pi model calls
    and optional coding lanes; OAuth refresh owners stay local.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(pattern=r"^[a-z][a-z0-9-]{0,30}$")
    docker_socket: Path
    label: str = ""
    aliases: tuple[str, ...] = ()
    fetch_policy: Literal["trusted_only", "neutral", "home", "disabled"] = "trusted_only"
    geo_region: str = ""
    model_call_parallelism: int = Field(default=1, ge=0, le=64)
    provider_parallelism: int = Field(default=0, ge=0, le=64)
    max_copy_back_bytes: int = Field(default=2 * 1024**3, ge=1)

    @field_validator("docker_socket")
    @classmethod
    def absolute_socket(cls, value: Path) -> Path:
        if not value.is_absolute():
            raise ValueError("node Docker socket must be absolute")
        return value


class ComputeSettings(BaseModel):
    """Hugging Face Jobs as an external, billed target for detached runs.

    Every job still needs the owner's button; these are the outer limits of what a lead may
    ask for.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    # The account or organization that pays.
    hf_namespace: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,95}$")
    # A private Storage Bucket for results; each job sees only its own folder.
    hf_bucket: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,95}/[A-Za-z0-9][A-Za-z0-9._-]*$")
    # Starts and stops jobs and reads the bucket. It never enters a job.
    hf_token_reference: str = Field(pattern=r"^(env|file):.+$")
    # What a job may be approved for: name -> reference. ``hf_token`` arrives as ``HF_TOKEN``.
    secrets: dict[
        Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,39}$")],
        Annotated[str, Field(pattern=r"^(env|file):.+$")],
    ] = Field(default_factory=dict)
    # Narrows the built-in hardware list; empty allows all of it.
    allowed_hardware: tuple[str, ...] = ()
    # The highest cap one job may ask for.
    max_spend_usd: Decimal = Field(default=Decimal(20), gt=0, le=1000)
    max_artifact_bytes: int = Field(default=2 * 1024**3, ge=1)
    # Hugging Face cannot restrict a job's network, so an egress profile is only declared
    # there. Until the owner of this server accepts that here, no job can be proposed.
    accept_unenforced_egress: bool = False

    @model_validator(mode="after")
    def keep_control_token_out_of_jobs(self) -> "ComputeSettings":
        if self.hf_token_reference in self.secrets.values():
            # With it a job could start more jobs, past any cap.
            raise ValueError("the token that starts jobs must not be offered to jobs")
        return self


class ExecutionSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    reviewer_profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    # Tried in order when the reviewer's account, quota, budget or provider is unavailable.
    reviewer_fallback_profile_ids: tuple[str, ...] = ()
    default_executor_profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    rootless_docker_socket: Path = Path("/run/user/1000/docker.sock")
    require_preflight: bool = True
    journal_root: Path = Path("/srv/vuzol/runtime-journal")
    journal_key_file: Path | None = None
    # How many provider turns run at once: bounded by the machine, not the accounts.
    provider_parallelism: int = Field(default=2, ge=1, le=256)
    # Model calls other services hand to this executor (vuzol.model_calls).
    model_call_parallelism: int = Field(default=2, ge=1, le=256)
    model_call_sandbox_profile: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    # Remote MCP servers a model call may use, and its sandbox may reach (name -> https URL).
    model_call_mcp_servers: dict[str, HttpUrl] = Field(default_factory=dict)
    # Remote MCP servers every Codex task worker gets, e.g. library docs; reviews
    # get none. Their hosts are added to the worker's proxy (name -> https URL).
    worker_mcp_servers: dict[str, HttpUrl] = Field(default_factory=dict)
    nodes: tuple[ExecutionNode, ...] = ()
    recovery_batch_size: int = Field(default=50, ge=1, le=1000)
    proxy_image: str | None = Field(
        default=None,
        pattern=r"^(?:[^\s@]+@)?sha256:[0-9a-f]{64}$",
    )
    # Small image with GNU tar that fills and empties node volumes; the sandbox image if unset.
    volume_helper_image: str | None = Field(
        default=None,
        pattern=r"^(?:[^\s@]+@)?sha256:[0-9a-f]{64}$",
    )
    proxy_runtime_root: Path = Path("/var/lib/vuzol-proxy-runtime")
    sandbox_seccomp_profile: Path | None = None
    sandbox_seccomp_profile_sha256: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
    )
    data_root: Path = Path("/srv/vuzol/data")
    # Long jobs that outlive their agent (vuzol.execution.detached_runs), per machine.
    detached_runs_per_node: int = Field(default=1, ge=1, le=16)
    detached_run_poll_seconds: int = Field(default=15, ge=1, le=600)
    # External billed compute for detached runs; absent means there is none.
    compute: ComputeSettings | None = None

    @field_validator(
        "rootless_docker_socket",
        "proxy_runtime_root",
        "sandbox_seccomp_profile",
        "data_root",
    )
    @classmethod
    def require_absolute_execution_path(cls, value: Path | None) -> Path | None:
        if value is None:
            return value
        if not value.is_absolute():
            raise ValueError("execution paths must be absolute")
        return value

    @model_validator(mode="after")
    def validate_seccomp_configuration(self) -> "ExecutionSettings":
        configured = self.sandbox_seccomp_profile is not None
        if configured != (self.sandbox_seccomp_profile_sha256 is not None):
            raise ValueError("sandbox seccomp path and digest must be configured together")
        if self.enabled and not configured:
            raise ValueError("enabled execution requires a pinned sandbox seccomp profile")
        ids = [node.id for node in self.nodes]
        if len(set(ids)) != len(ids):
            raise ValueError("execution node ids must be unique")
        return self


class BackupSettings(BaseModel):
    """Backup settings. Timers are never implied; capture is manual and gated."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    # Product "enabled" remains false-by-default and does not mean scheduled.
    enabled: bool = False
    # Manual APPLY capture gate (default off).
    capture_cli_permitted: bool = False
    # Manual APPLY restore gate (default off).
    restore_cli_permitted: bool = False
    # Restore DSN secret ref; loader grants it only to system:backup.
    restore_dsn_reference: str | None = Field(default=None, pattern=r"^(env|file):.+$")
    # Overall restore deadline passthrough; None means no CLI-imposed bound.
    restore_overall_timeout_seconds: float | None = Field(default=None, gt=0)
    # APPLY safety probes stay on unless explicitly disabled for a lab.
    restore_require_empty_target: bool = True
    restore_probe_capture_lock: bool = True
    staging_root: Path | None = None
    drill_root: Path | None = None
    keep_local_runs: int = Field(default=3, ge=1, le=100)
    keep_offhost_days: int = Field(default=28, ge=1, le=3_650)
    keep_failed_runs: bool = False
    min_free_bytes: int = Field(default=2_147_483_648, ge=0, le=10_000_000_000_000)
    rpo_seconds_target: int = Field(default=86_400, ge=60, le=604_800)
    rto_seconds_target: int = Field(default=7_200, ge=60, le=86_400)
    drill_database_name_suffix: str = Field(default="_restore", min_length=1, max_length=32)
    kek_reference: str | None = Field(default=None, pattern=r"^(env|file):.+$")
    postgres_container: str = Field(default="vuzol-postgres-1", min_length=1, max_length=64)
    postgres_dump_argv: tuple[str, ...] | None = None
    allow_non_loopback_dump: bool = False
    quiesce_mode: Literal["none", "manual"] = "none"
    deploy_path: Path = Path("/opt/vuzol")

    @field_validator("staging_root", "drill_root", "deploy_path")
    @classmethod
    def require_absolute_optional_root(cls, value: Path | None) -> Path | None:
        if value is None:
            return None
        if not value.is_absolute():
            raise ValueError("backup roots must be absolute when configured")
        return value

    @field_validator("drill_database_name_suffix")
    @classmethod
    def normalize_suffix(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("drill database name suffix must not be empty")
        if any(character.isspace() for character in cleaned):
            raise ValueError("drill database name suffix must not contain whitespace")
        return cleaned

    @field_validator("postgres_container")
    @classmethod
    def validate_container(cls, value: str) -> str:
        import re

        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", value):
            raise ValueError("postgres_container name is unsafe")
        return value

    @model_validator(mode="after")
    def validate_enabled_is_not_schedule(self) -> "BackupSettings":
        # enabled=true is reserved / still forbidden so timers cannot be smuggled.
        if self.enabled:
            raise ValueError(
                "backup.enabled cannot be true (timers not implemented); "
                "use capture_cli_permitted for manual capture only"
            )
        return self


class ResearchModelChoice(BaseModel):
    """A per-call research assignment on an existing provider account."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    profile_id: str = Field(pattern=r"^[a-z][a-z0-9_-]*$")
    model: str | None = Field(default=None, pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
    reasoning_effort: str | None = Field(
        default=None, pattern=r"^(none|low|medium|high|xhigh|max|ultra)$"
    )


class ProjectLeadSettings(BaseModel):
    """Opt-in project-lead overlay. Off leaves legacy sequencing as the only path."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    # Owner 2026-12-25: ordinary project work starts without a plan approval; risky, paid,
    # server and unclear work still asks (leadership/auto_start.py). Off asks as before.
    auto_start_plans: bool = True
    dreaming_enabled: bool = False
    dreaming_hour: int = Field(default=4, ge=0, le=23)
    default_goal_max_cost: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    # Empty means the feature can be on while no model is selected. The worker
    # then parks the goal with an explicit blocker instead of inventing a plan.
    profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    planner_profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    planner_strong_profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    reviewer_profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    reviewer_fallback_profile_ids: list[str] = Field(default_factory=list)
    # Empty preserves the project's planner_strong assignment.
    research_models: list[ResearchModelChoice] = Field(default_factory=list)
    # Tried in order when the assigned planner hits its quota or is unavailable.
    planner_fallback_profile_ids: list[str] = Field(default_factory=list)
    # Owner 2026-11-08: Muse stays the lead because it is cheap; a bad answer is redone.
    # From this many failed tries of one turn on, the turn goes to the first usable fallback.
    lead_fallback_profile_ids: list[str] = Field(default_factory=list)
    lead_fallback_after: int = Field(default=2, ge=1, le=3)
    # Wall-clock bound for each lead/review invocation, independent of model/provider.
    inference_timeout_seconds: int = Field(default=60, ge=1, le=600)
    # Claude CLI leads call their read tools over MCP inside one session instead of
    # returning JSON tool rounds. Other providers always keep the JSON rounds.
    native_read_tools: bool = False
    # Each entry schedules one safe resend; never more than three retries.
    model_retry_delays_seconds: tuple[
        Annotated[float, Field(ge=0, le=3600, allow_inf_nan=False)], ...
    ] = Field(default=(30, 120, 600), max_length=3)
    repeat_limit: int = Field(default=2, ge=1, le=20)
    # Research jobs at once across all projects. One: parallel research raced for the
    # same account and failed (live 2026-11-03); later ones simply queue.
    job_concurrency: int = Field(default=1, ge=1, le=100)
    # Lead turns at once across all projects; each goal still has one lead at a time.
    lead_parallelism: int = Field(default=1, ge=1, le=256)
    lease_seconds: int = Field(default=120, ge=30, le=3600)
    integration_branch_prefix: str = Field(default="vuzol-managed/", min_length=1, max_length=80)


class MonitorSource(BaseModel):
    """One unauthenticated public source."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(pattern=r"^[a-z][a-z0-9_-]{0,99}$")
    kind: Literal["rss", "github_releases", "hn", "reddit"]
    target: str = Field(min_length=1)
    interval_minutes: int = Field(default=60, ge=1)
    include: tuple[str, ...] = ()
    exclude: tuple[str, ...] = ()

    @model_validator(mode="after")
    def validate_target(self) -> "MonitorSource":
        import re
        from urllib.parse import urlsplit

        if self.kind == "rss":
            url = urlsplit(self.target)
            if url.scheme not in {"http", "https"} or not url.hostname or url.username:
                raise ValueError("monitor RSS target must be a public HTTP URL")
        if self.kind == "github_releases" and not re.fullmatch(
            r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", self.target
        ):
            raise ValueError("monitor GitHub target must be owner/repo")
        if self.kind == "reddit" and not re.fullmatch(r"[A-Za-z0-9_]+", self.target):
            raise ValueError("monitor Reddit target must be a subreddit name")
        return self


class MonitorSettings(BaseModel):
    """Default-off public monitoring; scheduling uses the assistant's timezone."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    chat_id: int | None = None
    message_thread_id: int | None = Field(default=None, ge=1)
    profile_ids: tuple[Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]*$")], ...] = ()
    interests: tuple[str, ...] = ()
    digest_hours: tuple[Annotated[int, Field(ge=0, le=23)], ...] = (9, 21)
    sources: tuple[MonitorSource, ...] = ()
    # Owner 2026-11-25: each news item its own message. Owner 2026-11-26: 15-20 a day at
    # first, interesting rather than only useful, so the verdicts show what they like.
    threshold: float = Field(default=0.5, ge=0, le=1)
    max_items: int = Field(default=10, ge=1, le=20)
    # The interests are rebuilt from the owner's verdicts this often.
    profile_days: int = Field(default=3, ge=1, le=30)
    # A message in the news topic is a discussion with the assistant.
    discussion: bool = True

    @field_validator("chat_id", "message_thread_id", mode="before")
    @classmethod
    def blank_is_unset(cls, value: object) -> object:
        # Compose passes an unset variable as an empty string.
        return None if value == "" else value

    @model_validator(mode="after")
    def validate_configuration(self) -> "MonitorSettings":
        if self.enabled and (
            not self.chat_id or self.message_thread_id is None or not self.profile_ids
        ):
            raise ValueError("monitor.enabled requires chat_id, message_thread_id and profile_ids")
        if len({source.id for source in self.sources}) != len(self.sources):
            raise ValueError("monitor source IDs must be unique")
        return self


class InboxSettings(BaseModel):
    """Owner 2026-10-31: forward anything to the bot in private; it builds a knowledge base."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    # OpenAI-compatible registry profiles of one model on several accounts: the
    # next one is tried when an account is out of quota or unavailable.
    profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    fallback_profile_ids: tuple[str, ...] = ()
    # OpenCode Go routes a key to its workspace by this header; not a secret.
    opencode_org_ids: dict[str, str] = Field(default_factory=dict)
    # Web search for answers: Brave (key read per search) first, then SearXNG.
    brave_key_file: Path | None = None
    searxng_url: str | None = None
    # Telegram sends a comment and the forwarded post as separate messages.
    settle_seconds: float = Field(default=3.0, ge=0.5, le=30)
    # Words without a reply apply to the last record only this long after it.
    followup_minutes: int = Field(default=120, ge=1, le=1440)
    context_messages: int = Field(default=15, ge=1, le=100)
    context_hours: float = Field(default=3, gt=0, le=168)
    timezone: str = "Europe/Amsterdam"
    timeout_seconds: float = Field(default=120, ge=5, le=600)

    @model_validator(mode="after")
    def require_model(self) -> "InboxSettings":
        if self.enabled and self.profile_id is None:
            raise ValueError("inbox.enabled requires inbox.profile_id")
        return self


class ProjectSetupSettings(BaseModel):
    """Owner 2026-11-08: the assistant creates projects; a root host unit does the setup."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    # A new project copies this project's sandbox, network, delivery and model choices.
    template_project_id: str = Field(default="diplom", pattern=r"^[a-z][a-z0-9_-]*$")
    # What caches the registry and must restart to see the new project.
    systemd_units: tuple[str, ...] = (
        "vuzol-executor.service",
        "vuzol-applier.service",
        "vuzol-static-publisher-worker.service",
    )
    compose_services: tuple[str, ...] = (
        "interpreter",
        "personal",
        "telegram-ingress",
        "telegram-delivery",
        "worker",
        "memory-writer",
        "mcp",
    )
    compose_command: tuple[str, ...] = ("/usr/local/bin/vuzol-compose",)
    # Running work gets this long to finish before the restart.
    idle_wait_seconds: int = Field(default=900, ge=0, le=7200)


class AssistantSettings(BaseModel):
    """Owner 2026-11-02: a master topic that takes errands and hands tasks to project leads."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    # The forum topic the assistant owns; every message there goes to it.
    chat_id: int | None = None
    message_thread_id: int | None = Field(default=None, ge=1)
    # An OpenAI-compatible profile, or a CLI one (Codex, Pi) the executor runs for it.
    # The model is the profile's, never fixed here.
    profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    fallback_profile_ids: tuple[str, ...] = ()
    opencode_org_ids: dict[str, str] = Field(default_factory=dict)
    # Earlier turns of the topic the model sees, oldest dropped first.
    history_turns: int = Field(default=12, ge=0, le=50)
    # Owner 2026-11-03: this topic is for real research, let it search.
    search_rounds: int = Field(default=5, ge=0, le=10)
    searches_per_round: int = Field(default=5, ge=1, le=10)
    # Owner 2026-11-08: a cheap model reads the web and the assistant gets its summary.
    # Empty: the assistant searches itself. Rounds of questions the assistant may ask it;
    # each question gets search_rounds of searching.
    research_profile_ids: tuple[str, ...] = ()
    research_rounds: int = Field(default=2, ge=0, le=5)
    # The assistant model's own web search (Codex), which reads everything at its price.
    native_search: bool = False
    # Remote MCP tools for the assistant (name -> URL), e.g. kiwi flight search. The executor
    # runs only those its own model_call_mcp_servers lists.
    mcp_servers: dict[str, str] = Field(default_factory=dict)
    timezone: str = "Europe/Amsterdam"
    timeout_seconds: float = Field(default=180, ge=5, le=900)
    # Owner 2026-11-23: the owner's Google Calendar and Gmail (read-only), from the token
    # file vuzol.cli.google_login writes. Unset or missing file: no calendar, no mail.
    google_token_path: Path | None = None
    # Owner 2026-11-25: a cheap model reads new mail every hour and offers what to do with it
    # (an event to add, a reminder before a renewal). Empty: mail is read only when asked.
    mail_profile_ids: tuple[str, ...] = ()
    mail_check_minutes: int = Field(default=60, ge=15, le=1440)
    # Local hours [start, end) without checks; the first check after them reads the night.
    mail_quiet_hours: tuple[int, int] = (23, 8)
    # Owner 2026-11-25: the first check after the quiet hours is a morning briefing.
    briefing: bool = True
    # Once a night the owner's own messages of the day are reviewed for durable facts, which
    # go to the global memory with an undo button; memory_review_hour is local.
    memory_review: bool = True
    memory_review_hour: int = Field(default=4, ge=0, le=23)
    # An isolated Playwright browser (deploy/browser), reached over a unix socket the SSH tunnel
    # forwards, or a plain URL. Neither set: the assistant has no browser tool.
    browser_socket_path: Path | None = None
    browser_url: str | None = None
    browser_token_file: Path | None = None
    # Rounds of browser actions the assistant may take before it must answer.
    browser_max_steps: int = Field(default=4, ge=1, le=10)

    @field_validator(
        "google_token_path",
        "browser_socket_path",
        "browser_url",
        "browser_token_file",
        mode="before",
    )
    @classmethod
    def blank_path_is_unset(cls, value: object) -> object:
        return None if value == "" else value

    @field_validator("chat_id", "message_thread_id", mode="before")
    @classmethod
    def blank_is_unset(cls, value: object) -> object:
        # Compose passes an unset variable as an empty string.
        return None if value == "" else value

    @model_validator(mode="after")
    def require_topic_and_model(self) -> "AssistantSettings":
        if self.enabled and (
            self.profile_id is None or self.chat_id is None or self.message_thread_id is None
        ):
            raise ValueError("assistant.enabled requires profile_id, chat_id, message_thread_id")
        return self


class ChatSettings(BaseModel):
    """Opt-in read-only conversation, independent of project executor preferences."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    profile_id: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]*$")
    # Capability opt-in, not "every answer is a post": delivery chooses a
    # rich post only for a multi-part reply or rich-only structure (tables).
    rich_messages: bool = False
    memory_enabled: bool = False

    @model_validator(mode="after")
    def require_responder(self) -> "ChatSettings":
        if self.enabled and self.profile_id is None:
            raise ValueError("chat.enabled requires an explicit chat.profile_id")
        return self


class GitHubPublisherSettings(BaseModel):
    """Isolated GitHub private-repository publisher and Actions CI sync."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    owner: str = ""
    is_org: bool = False
    token_file: Path = Path("/var/lib/vuzol/secrets/github-publisher.token")
    api_base_url: str = "https://api.github.com"
    poll_interval_seconds: float = Field(default=3.0, gt=0, le=60)
    artifact_max_bytes: int = Field(default=250 * 1024 * 1024, ge=1)


class Settings(BaseSettings):
    """Process settings loaded at the composition boundary."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_prefix="VUZOL_",
        env_nested_delimiter="__",
        extra="forbid",
        frozen=True,
    )

    environment: Literal["development", "test", "production"] = "development"
    service_name: str = Field(default="vuzol", min_length=1)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    host: str = "127.0.0.1"
    port: int = Field(default=8000, ge=1, le=65535)
    worker_poll_interval_seconds: float = Field(default=1.0, gt=0, le=60)
    registry_file: Path | None = None
    registry_overlay_file: Path | None = None
    project_template_id: str = Field(default="vuzol", pattern=r"^[a-z][a-z0-9_-]*$")
    project_discussion_enabled: bool = False
    project_lead: ProjectLeadSettings = ProjectLeadSettings()
    chat: ChatSettings = ChatSettings()
    monitor: MonitorSettings = MonitorSettings()
    inbox: InboxSettings = InboxSettings()
    assistant: AssistantSettings = AssistantSettings()
    project_setup: ProjectSetupSettings = ProjectSetupSettings()
    # J5 canary: at most one Jev decision kind in a small deterministic cohort.
    # Empty means disabled (the default); the kill switch freezes kinds.
    jev_enabled_kinds: tuple[str, ...] = ()
    jev_canary_percent: int = Field(default=0, ge=0, le=100)
    jev_kill_switch_kinds: tuple[str, ...] = ()
    database_dsn_reference: str | None = Field(default=None, pattern=r"^(env|file):.+$")
    telegram_bot_token_reference: str | None = Field(default=None, pattern=r"^(env|file):.+$")
    allowed_user_ids: tuple[int, ...] = ()
    allowed_chat_ids: tuple[int, ...] = ()
    repository_root: Path = Path("/srv/vuzol/repositories")
    worktree_root: Path = Path("/srv/vuzol/worktrees")
    artifact_root: Path = Path("/srv/vuzol/artifacts")
    artifact_delivery_uid: int | None = Field(default=None, ge=1)
    downloads_root: Path = Path("/srv/vuzol/downloads")
    downloads_base_url: str = "https://hryshyn.dev/download"
    telegram_file_max_bytes: int = Field(default=45 * 1024 * 1024, ge=1)
    download_file_max_bytes: int = Field(default=500 * 1024 * 1024, ge=1)
    # Static publishing: the publisher refuses to start without both public URLs.
    static_site_root: Path = Path("/srv/vuzol/sites/public")
    static_site_base_url: HttpUrl | None = None
    preview_site_root: Path = Path("/srv/vuzol/sites/preview")
    preview_site_base_url: HttpUrl | None = None
    preview_gateway_host: str = "127.0.0.1"
    preview_gateway_port: int = Field(default=8091, ge=1024, le=65535)
    preview_export_max_bytes: int = Field(default=250_000_000, ge=1)
    preview_export_max_files: int = Field(default=100_000, ge=1)
    secret_file_root: Path = Path("/run/secrets")
    concurrency: ConcurrencyLimits = ConcurrencyLimits()
    database: DatabaseSettings = DatabaseSettings()
    retention: RetentionDefaults = RetentionDefaults()
    telegram: TelegramSettings = TelegramSettings()
    interpretation: InterpretationSettings = InterpretationSettings()
    workflow: WorkflowSettings = WorkflowSettings()
    execution: ExecutionSettings = ExecutionSettings()
    limits: HardLimits = HardLimits()
    redaction_patterns: tuple[str, ...] = ()
    backup: BackupSettings = Field(default_factory=BackupSettings)
    disk_pressure: DiskPressureSettings = Field(default_factory=DiskPressureSettings)
    subscription_limits: SubscriptionLimitSettings = Field(
        default_factory=SubscriptionLimitSettings
    )
    secret_ingress: SecretIngressSettings = Field(default_factory=SecretIngressSettings)
    capability_provisioning: CapabilityProvisioningSettings = Field(
        default_factory=CapabilityProvisioningSettings
    )
    dependency_provisioning: DependencyProvisioningSettings = Field(
        default_factory=DependencyProvisioningSettings
    )
    github_publisher: GitHubPublisherSettings = Field(default_factory=GitHubPublisherSettings)

    @field_validator(
        "repository_root",
        "worktree_root",
        "artifact_root",
        "downloads_root",
        "static_site_root",
        "preview_site_root",
        "secret_file_root",
        "registry_overlay_file",
    )
    @classmethod
    def require_absolute_root(cls, value: Path | None) -> Path | None:
        if value is None:
            return None
        if not value.is_absolute():
            raise ValueError("configured roots must be absolute")
        return value

    @model_validator(mode="after")
    def require_distinct_storage_roots(self) -> "Settings":
        roots = (
            self.repository_root,
            self.worktree_root,
            self.artifact_root,
            self.capability_provisioning.toolchain_root,
            self.capability_provisioning.download_cache_root,
            self.dependency_provisioning.environment_root,
            *((self.execution.journal_root,) if self.execution.journal_key_file else ()),
        )
        resolved = tuple(root.resolve() for root in roots)
        for index, root in enumerate(resolved):
            for other in resolved[index + 1 :]:
                if root == other or root in other.parents or other in root.parents:
                    raise ValueError(
                        "repository, worktree, artifact, and toolchain roots must be distinct"
                    )
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Load and cache process settings."""

    return Settings()

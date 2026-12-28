# Configuration

Vuzol separates process settings, non-secret registries, and secret values.

## Format

Process settings use `VUZOL_` environment variables with `__` for nested fields. Static project,
provider-profile, and Telegram-topic registries are authored in TOML by convention (the loader
selects TOML or JSON purely by file suffix, which is also how the JSON overlay fragment is read).
TOML was selected because Python 3.12
parses it without a runtime dependency, it supports typed tables and arrays, and application modules
never need to parse it directly.

See `.env.example` and `config/registries.example.toml`.

## Startup

Set `VUZOL_REGISTRY_FILE` to enable a registry document. Before app or worker startup, Vuzol validates:

- stable IDs and cross-references;
- enabled project paths under `VUZOL_REPOSITORY_ROOT`;
- known capabilities and positive limits;
- fallback references and cycles;
- provider roles, cost classes, fallback compatibility, and API/CLI field separation;
- unique CLI runtime identities and non-overlapping absolute state directories;
- topic-to-project mappings;
- network destination policy;
- the scoped secret-access policy, including presence of the configured database DSN and
  Telegram bot-token references.

Per-profile provider credentials are resolved lazily on first provider use rather than at startup;
a missing profile credential surfaces when a provider call resolves it. Invalid configuration stops
the process before it starts accepting work.

Capability provisioning uses three mutually separate absolute roots: the root-readable staged
bundle directory, managed toolchain storage, and the content-addressed download cache. Dependency
provisioning has its own environment root and is independently default-off. Enabling dependency
provisioning requires the executor's controlled proxy runtime because package managers never receive
direct egress.

`VUZOL_REGISTRY_OVERLAY_FILE` optionally points to the JSON registry fragment owned by the bounded
project provisioner. Static configuration is loaded first and the overlay is appended before the
same cross-registry validation and revision calculation. The provisioner writes the overlay with an
atomic replace only after the new repository and Telegram thread exist. Duplicate IDs, path escapes,
or an invalid inherited project policy prevent activation.

## Features and where they run

Each subsystem is a settings group (`VUZOL_<GROUP>__<FIELD>`), defined in
`src/vuzol/config/settings.py`. Containers take theirs from `deploy/production/compose.yaml`
and `/srv/vuzol/.env`; host units from `/etc/vuzol/*.env` (see the deployment guide). Every
process must agree on `project_lead.enabled`.

| Group | Runs in | Main fields |
| --- | --- | --- |
| `project_lead` | executor lanes | `enabled`, `profile_id`, `reviewer_profile_id`, `lead_fallback_profile_ids`, `planner_fallback_profile_ids`, `research_models`, `lead_parallelism`, `model_retry_delays_seconds`, `default_goal_max_cost`, `native_read_tools`, `auto_start_plans` (default on: ordinary project work starts without a plan approval), `dreaming_enabled`, `dreaming_hour` |
| `assistant` | interpreter | `enabled`, `chat_id`, `message_thread_id`, `profile_id`, `fallback_profile_ids`, `research_profile_ids`, `mcp_servers`, `native_search`, `timezone`, `timeout_seconds`, `briefing`, `memory_review` (default on), `memory_review_hour` |
| `inbox` | interpreter | `enabled`, `profile_id`, `fallback_profile_ids`, `brave_key_file`, `searxng_url`, `settle_seconds` |
| `monitor` | interpreter | `enabled`, `chat_id`, `message_thread_id`, `profile_ids`, `interests`, `digest_hours`, `sources` ([Monitor](MONITOR.md)) |
| `project_setup` | `vuzol-project-setup` (root) | `enabled`, `template_project_id` |
| `execution` | executor | `provider_parallelism`, `model_call_parallelism`, `model_call_sandbox_profile`, `model_call_mcp_servers`, `worker_mcp_servers`, `nodes`, `detached_runs_per_node`, `detached_run_poll_seconds`, `compute`, `proxy_image`, `volume_helper_image`, `rootless_docker_socket` |
| `chat` | interpreter | `/think` discussion mode: `enabled`, `profile_id`, `rich_messages`, `memory_enabled` |

`execution.nodes` is a list of `{id, docker_socket, model_call_parallelism,
provider_parallelism, max_copy_back_bytes}`; each node's socket is forwarded by
`vuzol-node-tunnel@<id>` from `/etc/vuzol/nodes/<id>.env` ([Second node](SECOND_NODE.md)).
`VUZOL_NODE_OPS_SSH` in the same file is the separate login for
[server operations](../deploy/production/README.md) on that node.
`execution.volume_helper_image` is the small image that copies files in and out of node volumes
(`Dockerfile.volume-helper`), pinned as `sha256:<id>` or `<name>@sha256:<digest>`. Unset, the
sandbox image does it, so this host needs that one too. The helper is never pulled: before setting
it, load the same image into the rootless Docker of this host and of every node:

```console
docker build -f Dockerfile.volume-helper -t vuzol-volume-helper .
docker save vuzol-volume-helper | docker --host unix://<socket> load
docker --host unix://<socket> image inspect --format '{{.Id}}' vuzol-volume-helper
```

The value must resolve on all of them; an image that is missing somewhere fails the copy there.

`execution.compute` turns on external billed jobs and is read by the executor only:
`{hf_namespace, hf_bucket, hf_token_reference, secrets, allowed_hardware, max_spend_usd,
max_artifact_bytes, accept_unenforced_egress}`. `hf_namespace` pays; `hf_bucket` is an existing
private Storage Bucket (`owner/name`). `hf_token_reference` needs rights for Jobs and the
bucket; `secrets` maps names a job may ask for to other `env:`/`file:` references, best a
read-only token, and must not contain the first one. `max_spend_usd` is the highest cap of one
job (20 by default). See [External compute](CODING_RUNTIME.md#external-compute).
MCP server maps are `{"name": "https://..."}`: an agent can use a server only when both its
own role lists it and the executor's allowlist has the same URL.

### Secret redaction

`redaction_patterns` adds regular expressions to the built-in list in
`vuzol.execution.secret_patterns`; they redact stored artifacts and reject diffs. Of the built-in
ones only the unmistakable formats reject a diff. After changing the built-in list run
`python -m devtools.sync_secret_patterns`: the host's ops runner carries a copy of it.

## Registry interfaces

- `ProjectRegistry.get(project_id)` returns normalized immutable project configuration;
- `ProfileRegistry.find_candidates(required_capabilities)` returns enabled compatible profiles;
- `TopicRegistry.resolve(chat_id, message_thread_id)` resolves stable Telegram scope;
- `ScopedSecretResolver.get(reference, consumer_scope)` resolves a secret only for its declared consumer.

Unknown lookups raise `RegistryError`; unavailable or unauthorized secrets raise `SecretResolutionError` without including the secret value.

## Secrets

Registry files contain references such as `env:OPENAI_API_KEY` or `file:openai_api_key`, never values. File references are constrained to `VUZOL_SECRET_FILE_ROOT`. Each provider credential is scoped to `profile:<profile-id>`; system database and Telegram references use their own scopes.

Backup production/restore DSNs and KEKs also use `env:` or `file:` references. Restore DSN and KEK
references are scoped to `system:backup`; a shared production database reference has the union of
`system:database` and `system:backup`. File KEKs are resolved beneath `VUZOL_SECRET_FILE_ROOT`
after symlink-aware containment checks.

Secret values are validated for presence but are not stored in configuration objects, revisions, string representations, or logs.

## Revisions and reloads

Every validated registry document has a deterministic SHA-256 revision over normalized non-secret content. A run snapshot can retain its project and profile revisions so ordinary display or validation-command changes do not mutate in-progress work.

Security-sensitive changes take effect immediately. Removed or disabled projects and profiles,
capability or role revocation, credential-reference, runtime-identity, state-directory, accounting,
repository, sandbox, network, or delivery-policy changes block an old snapshot until policy
re-evaluates it.

## Hard limits

Typed settings define positive defaults for concurrency, retention, artifact sizes, provider
attempts, provider-call/step/task token budgets, and step/task/daily cost and quota units. A goal
has its own cost cap (`project_lead.default_goal_max_cost`, changed per goal with `/lead limits`). Provider routing reserves these limits atomically before each call.
Known usage reconciles the reservation; unknown usage retains a conservative charge. Budget modes
affect preference but cannot bypass hard limits or security policy.

See [Provider routing](PROVIDERS.md) for profile fields, deterministic precedence, health, quota,
fallback, and Codex isolation rules.

## Retention maintenance

`VUZOL_RETENTION__SWEEP_BATCH_SIZE` bounds the number of cleanup actions in one sweep (default 50);
`VUZOL_RETENTION__SWEEP_LOCK_TIMEOUT_SECONDS` bounds lock acquisition (default 5 seconds). Failed
or blocked worktree retention cannot be shorter than completed-worktree retention.
`VUZOL_RETENTION__RUNTIME_JOURNAL_DAYS` (default 30) and
`VUZOL_RETENTION__RUNTIME_JOURNAL_MAX_BYTES` (default 400 MiB) bound the invocation traces.

`vuzol-retention` is dry-run by default. Filesystem and database mutation requires the explicit
`--apply` flag; production runs it nightly from `vuzol-retention.timer`.

## Backup capture foundation

`VUZOL_BACKUP__ENABLED` remains fail-closed and cannot be set to true. Manual capture has a separate
gate, `VUZOL_BACKUP__CAPTURE_CLI_PERMITTED`, which defaults to false. `vuzol-backup capture`
defaults to dry-run and requires both that configuration gate and `--apply` before it can write a
local package.

Optional staging and drill roots must be absolute. Retention counts and RPO/RTO targets are bounded,
and drill database names must satisfy the isolation naming rule documented below. Capture re-runs the
production-root isolation guards, streams a PostgreSQL custom dump directly into chunked
AES-256-GCM ciphertext, and publishes an explicitly partial manifest. A KEK reference uses only
`env:` or a file beneath the configured secret root.

Capture remains manual and local only: it installs no timer and contacts no off-host destination.
A local encrypted package is therefore not evidence of durable backup or recoverability. The B3
restore drill below tests a local package; it does not create off-host durability.

## Backup restore drills

`vuzol-backup restore` is installed but default-off. Shipping the command does not authorize an
APPLY restore and does not change production configuration. `VUZOL_BACKUP__RESTORE_CLI_PERMITTED`
defaults to false, `VUZOL_BACKUP__ENABLED` still cannot be true, and no restore timer is installed.

Restore is deliberately partial PostgreSQL recovery into an isolated drill database. It is not
full-cluster or full-application disaster recovery. The restore DSN must be local, distinct from
the production database, and its database name must either end with the configured suffix
(default `_restore`) or contain an underscore-delimited `drill` segment, such as `vuzol_drill` or
`vuzol_drill_2026`. Independently, the filesystem `drill_root` must resolve outside all production
roots. The product path never creates or drops the target database and never adds
`pg_restore --clean` or free-form restore arguments.

### Restore settings

| Setting | Default | Meaning |
|---------|---------|---------|
| `VUZOL_BACKUP__RESTORE_CLI_PERMITTED` | `false` | First APPLY gate; dry-run and crypto verification do not enable it |
| `VUZOL_BACKUP__RESTORE_DSN_REFERENCE` | unset | `env:`/`file:` reference for the isolated restore DSN; `system:backup` only |
| `VUZOL_BACKUP__RESTORE_OVERALL_TIMEOUT_SECONDS` | unset | Optional positive finite deadline for the supervised `pg_restore` stage on APPLY |
| `VUZOL_BACKUP__RESTORE_REQUIRE_EMPTY_TARGET` | `true` | Require no user relations before APPLY |
| `VUZOL_BACKUP__RESTORE_PROBE_CAPTURE_LOCK` | `true` | Probe the capture lock before APPLY |

Related required values are `staging_root`, `drill_root`, the production database DSN reference,
and, for crypto verification or APPLY, `kek_reference`. Pure dry-run does not load the KEK.

### Restore command

```text
vuzol-backup restore --run-id <uuid> [--json]
vuzol-backup restore --run-id <uuid> --verify-crypto [--json]
vuzol-backup restore --run-id <uuid> --apply \
  --i-understand-partial-postgres-only [--json]
```

| Flag / mode | Contract |
|-------------|----------|
| default / `--dry-run` | Package and isolated-target preflight; no `pg_restore` |
| `--verify-crypto` | Fully consumes and authenticates encrypted PostgreSQL data; no APPLY permission required |
| `--apply` | Requires `restore_cli_permitted=true` and the acknowledgement flag |
| `--staging-root` | Optional root override; package selection remains root plus `--run-id` only |
| `--timeout-seconds` | Positive finite override for the supervised `pg_restore` stage on APPLY; unused by dry-run and verify-crypto |
| `--allow-non-empty-target` | Lab-only skip of the empty-target check; never performs cleanup or DROP |
| `--production-dsn-reference` / `--restore-dsn-reference` | Secret references only, never literal DSNs |

Raw `--dsn`, `--password`, and KEK-value flags are not accepted, including argparse
abbreviations. Reports and logs use fixed operational codes and redacted payloads.

On APPLY, the capture advisory lock is probed and immediately released; it is not held throughout
restore. A capture can therefore start after a successful probe (known TOCTOU residual). The empty
target check is on by default. For returned post-spawn APPLY failures, JSON reports
`target_may_be_dirty`; default text output does not include that field. The CLI currently passes no
cooperative cancellation callback. A hard interrupt may produce no structured report at all; if
APPLY may have started, assume the isolated target is dirty and recreate it outside the product
command.

None of these settings or commands enables production restore, scheduled restore, off-host
publication, or automatic database creation/deletion.

## Workflow runtime

`VUZOL_WORKFLOW__*` settings bound polling, lease and heartbeat timing, retry backoff, recovery batch
size, claim candidates, and graceful-shutdown deadline. Defaults are a 60-second lease, 15-second
heartbeat, 30-second shutdown deadline, 2-120-second retry range, and 15-second recovery interval.
Validation requires heartbeat to remain below one third of the lease.

Control, light, heavy, and privileged concurrency use `VUZOL_CONCURRENCY__*`. Step claims enforce
both the queue-class limit and any assigned provider-profile concurrency limit transactionally.
`VUZOL_INTERPRETATION__AUTOMATIC_EXECUTION_ENABLED=false` materializes interpreted workflows but
leaves them waiting for an authenticated `start` control.

Optional disk low-watermark for **new heavy** work uses `VUZOL_DISK_PRESSURE__MIN_FREE_BYTES`
(default `0` = disabled). When positive, free space is measured with `statvfs` on
`VUZOL_DISK_PRESSURE__PATHS` if set, otherwise on `worktree_root` and `artifact_root`. HEAVY
claims are deferred without leasing; control/light work, recovery, and retention are not gated.
Probe failures fail closed for new heavy work only. Residual race after claim is re-checked before
worktree preparation and requeued as retryable `disk_pressure` (attempt refunded).

# Changelog

This file records completed implementation changes, not plans or speculative ideas.

## 2026-12-28

- A lead that repeats an identical read in one turn gets a short hint that the result is already above,
  not a second copy. Other arguments, a read that failed and a new turn still read. This holds for JSON
  rounds and native reads; the receipt marks such a call `duplicate`.
- Every decided lead turn logs one `lead.turn_efficiency` event: rounds, reads executed, duplicates
  suppressed, wall time, and input, cache-read, cache-creation and output tokens, with the profile
  and prompt revision. It holds no arguments, results or replies. A count nobody reported is null;
  `resumed` marks a turn continued after a restart, whose wall time is partial. No migration.
- `vuzol-outbox-replay --list-ambiguous` shows outbox rows whose delivery outcome is unknown, and
  `--resolve-ambiguous UUID --as delivered|dead_letter --apply` settles one under a row lock, with an
  `ops.outbox.ambiguous_resolved` event naming the operator. `dead_letter` makes the row eligible for
  the usual replay. Any other state is refused. No migration.
- Retention deletes delivered outbox rows after 90 days, in batches of 1,000 and at most 20 batches a
  night. Rows still looked up stay: those of unfinished goals and active discussions, applied dreams,
  todo and memory lists, lead questions. Files in `artifacts/.quarantine` go 60 days after they were
  moved there.
- The screenshots of a finished `browser_read` job (up to 3) arrive in the project topic as silent
  photos, captioned with the page's title and address and marked as an unverified read-only
  snapshot. The outbox names only the job and the picture; the image is read from `lead_jobs` when
  it is sent. A photo is retried on a rate limit or when no connection was made, never after a send
  whose outcome is unknown. The lead still sees only what was captured. No migration.
- The assistant's own browser profile connects through the same local proxy as the isolated sessions:
  it reaches only the public address that was checked, so a public page can no longer redirect it to
  a private, loopback or link-local one. Logins, cookies, forms and any public host work as before.
  `vuzol-browser` must be rebuilt.
- The lead asks one short question when a message names a skill, tool or target it cannot recognize,
  and plans nothing until it is answered. Asked to retry after a failed or empty review, it revises
  the existing plan and names the missing files and fixes (lead prompt v35).
- Stored artifacts and the output of server operations are redacted by one list of secret formats
  (`vuzol.execution.secret_patterns`), copied into `vuzol-ops-runner.sh` by
  `python -m devtools.sync_secret_patterns`; a test compares the two. New in one or both: bearer
  headers, JWTs, AWS, Google and Hugging Face keys, Telegram bot tokens, WireGuard keys,
  `--token VALUE`, `credentials: ...`, URL passwords with `/` or `@`, and private keys that are
  padded or lack their beginning or end. Checksums, image digests and `host:port/...@...` stay
  readable. The formats that reject a worker's diff are the same as before.
- A lead can have public web pages read for it: `start_job {kind: "browser_read", goal, start_urls,
  allowed_hosts, max_steps}` (migration `e0a2c4d6f8b1`), up to 5 hosts and 12 steps. The `personal`
  service runs the job with the assistant's research model and returns a short answer, the addresses
  visited and up to 3 screenshots, marked as untrusted, through `job_finished`. The lead sees what
  was captured, not the images. A job nobody reads within an hour fails with `browser_unavailable`.
- The browser service has isolated sessions, `POST /sessions` and `DELETE /sessions/{id}`: at most
  two, with a time limit, no cookies of the assistant and only the named hosts. A `read` session
  sends nothing but GET and HEAD, checks every redirect before following it, and connects only to
  the public address it checked. `vuzol-browser` must be rebuilt; with an old one the jobs fail.
- `execution.volume_helper_image` names a small image (`Dockerfile.volume-helper`: GNU tar and ACL
  tools) that copies files in and out of node volumes. Unset, the sandbox image still does it.

## 2026-12-26

- The browser service itself refuses to click, type or press without an approved step. `/action` only
  reads and opens; `/confirm` takes the step the owner pressed a button for and checks the page
  address, the element's role, name, text and form target, and the values already typed. A changed or
  ambiguous element is refused with 409. A step whose answer was lost becomes `unknown` and is never
  offered again as if it had not run. `vuzol-browser` must be rebuilt; an old one refuses confirmed
  steps.
- A detached run can call a batch model (migration `d8f0b2c4e6a9`): `batch_profile` must be named in
  the approved plan, `max_requests` goes up to 50,000. A proxy container of its own holds the key and
  is the program's only network. Requests and tokens are in the row and on the card. The LLM bridge
  now answers 402 instead of 429 when its request cap is used up. The proxy image must be rebuilt.
- A Telegram deploy needs an approved database row (migration `c6e8a0b2d4f7`, `deploy_requests`),
  which the host runner claims once, and only a full SHA is accepted. The `worker` container no
  longer sees the deploy queue. A deploy is cut off after 45 minutes and reported, never repeated.
  `deploy.sh <commit>` by hand works as before.
- The health report and the 10-minute alerts also watch containers, the retention, ops and deploy
  timers, node and browser tunnels, messages nobody picks up, a deploy queued for over 30 minutes,
  an approved operation not started within 5, and a sweep that removes nothing on a disk over
  80% full.
- Retention covers `runtime-journal`: traces older than 30 days go, then the oldest above 400 MB,
  never those under 48 hours old or of a live process.
- An 18-case corpus of realistic lead and planner requests, `evals/realistic18.json`, with a runner
  for models behind their CLIs or an API profile (`evals/realistic18.py`; `check` works offline).
  The built-in evaluator gives planners the same `work_kinds`, `server_ops`, `execution_targets` and
  `data_inputs` as production.
- A server operation cannot be started from a card older than 24 hours: the owner is told to ask
  for a new one. Old `v1:` task buttons without a version work only for the task's owner, in its
  topic, on the task's own card and while that card is current; otherwise a fresh card is sent.
- `vuzol-main` is part of the node check and can be named in the other node operations. The
  `remote_*` ones need `VUZOL_NODE_OPS_SSH` for it.
- The egress proxy passes the end of a stream on to the other side instead of waiting for the idle
  limit, and parallel requests can no longer exceed the LLM bridge's request cap.
- The morning briefing ends with «Ждут тебя»: every goal that waits for the owner, one line each
  with its age («5 д»), however old. The server writes the list. Paused goals are left out.
- A plan item blocked a second time for the same reason goes to the owner with one message instead
  of back to the lead. Numbers and ids in the reason are ignored; a new scope or an owner's answer
  starts the count over.
- Claude's cache writes are recorded (migration `b5d7f9a1c3e6`,
  `usage_records.cache_creation_input_tokens`) and count as input in `/stats`, so its cache hit
  rate is no longer overstated. Older calls keep an empty value.
- Each applied dream and retrospective leaves one log line (`lead.dream_applied`,
  `lead.retrospective_applied`).
- Todos are real (migration `a4c6e8f0b2d5`): inbox records with a state, a due date and an
  "important" flag. The assistant sees the open ones, adds, completes, changes and drops them, and
  the morning briefing lists what is due. «Покажи туду» or `/todo` sends one message with a ✅ per
  item, redrawn in place. A near-identical open todo is refused, over MCP too. Notes already tagged
  `todo` or `туду` become open todos, except birthday rules («ДР …»).
- Every night at 04:00 (`assistant.memory_review`, on by default) the assistant reviews what the
  owner wrote that day in its topic and adds, replaces or drops notes about them within the
  4,000-byte budget. It reads only the owner's own words: no mail, briefings, web text, forwards or
  audio files. A change is one line, "🌙 Запомнила: …", with an undo button. `/memory` in the
  assistant topic shows these notes and forgets one with 🗑.
- Mail offers are quieter: the model sees the last 20 decided offers and the notes about the owner,
  and does not repeat what was dismissed. Only what expires within 24 hours or needs a reply is
  sent at once; the rest waits for the morning briefing, where advertised events get one line at
  most. One-time codes are cut out of mail before the model reads it.
- Secret redaction no longer freezes a worker on output with many private key headers: the
  pattern is linear, scans run outside the event loop, the size limit is checked first, and a
  key cut off before its end is hidden too. The server operations runner no longer hangs on
  long runs of blank lines.
- Retention removes the worktree of a completed task three days after its result was delivered,
  as documented, instead of after the 14-day stamp. Two kinds of rows that were never cleaned
  now are: `active` worktrees of tasks finished 14 days ago with no live process, and worktrees
  and artifacts of finished runs that still list `pending` steps.
- The daily health report calls a step stuck only when nothing holds it back: steps behind an
  unfinished one, steps queued within the last hour and tasks waiting for the owner are left out.
- Lead calls through Pi reuse one session id per goal and profile, and the inbox and assistant
  API calls one per purpose and profile, instead of a random id on every request, so OpenCode Go
  can route them to the same prompt cache. The sandbox accepts only the id stored with the
  request. Monitor calls keep a fresh id each.
- The Pi input starts with what every call repeats (policy, schema, instructions) and ends with
  the changing state, and all rounds of a lead turn send the same schema, so the prompt cache can
  reuse it. A tool call after the read limit is still refused. The assistant, mail, briefing and
  research prompts no longer hold the time: `now` is the last field of their input.
- Watches know the current time and what the previous check found, never announce an offer that
  has ended, and can run at a fixed local time of day ("каждый день в 17:05") that does not drift.
- The assistant sees the last 12 entries of the conversation whatever the mail brings; at most two
  recent mail posts and any post the owner replies to come on top. It also sees what became of a
  plan to create a project, and such a plan closes once the project exists.
- The full test suite collects again: two test files no longer share the module name
  `test_auto_start`.

## 2026-12-25

- A plan of ordinary project work starts without the owner's approval
  (`leadership/auto_start.py`, on by default, `VUZOL_PROJECT_LEAD__AUTO_START_PLANS=false`
  restores the old behaviour). The server decides, not the lead: high or privileged risk, an
  approval flag, server operations, paid batch models, environment changes, outside effects
  named in the plan, a question only the owner can answer, a request from outside without its
  own grant and a wish to see the plan first still show the plan card, now with the reason it
  asks. A start covers one plan revision and is recorded as the policy's, never the owner's.
  Goal review and the owner's acceptance into `main` are unchanged.
- The start is one card of at most four lines: what is being done, how it will be checked,
  `⏸ Пауза` and `⏹ Остановить`. Either button works on an older copy of the card too.
- Cards are written for a customer. The live card names only the current step; the final one
  says what was done in up to three lines, the key figures and that the independent check
  passed. An approved plan shrinks to a line per step, a finished plan sends no message of its
  own, and commits, branches and ids are gone from closing and incoming-request notices.
- Prompts: lead v32 keeps replies to three sentences on outcomes, planner v12 defines the risk
  levels, because its flags are now what holds a risky plan.
- `/model` also opens in the task dashboard topic, sets the models of the assistant, inbox and
  monitor (`system_role_model_overrides`, applied from the next turn or run), shows the weekly
  quota left or a cooldown on every profile, and edits its card in place. The command message
  is removed and `❌` closes the card.
- `/stats` has three tabs on one card: subscription limits, outcomes of goals and tasks over 7
  and 30 days, and model usage over 7 days with cache hits counted the way each provider
  reports them.

## 2026-12-24

- Project leads: a finished model answer is no longer lost when the runtime guard stops
  inside its own database query; a correct goal review is no longer rejected for also
  naming a file left out of the snapshot for size; a wakeup of a goal with a live turn
  waits instead of being reclaimed ~40 times a second; a lost turn records its reason.
- The lead sees `start_spec` and `accept_spec` only when the command would work, with
  `start_blocked` otherwise (prompt v26). A start in the turn that accepts a result is left
  to the next wakeup, progress wakeups during a running task ask no model, and accepting
  what the owner just approved or tapping an answered question twice is not a refusal.
- The replan button answers the question the goal waits on, so the revised plan starts by
  itself when its risk allows; an answer to the lead's question authorizes the skip, park or
  close it was asked about; a preapproved request keeps its approval when the goal it was
  sent to finishes first; a refused command no longer replaces the owner's open question.
- Plan card text over 240 characters is shortened instead of rejecting the plan, and a
  rejected plan tells the lead what was wrong.
- Owner alerts name what broke and what to do. A stopped task reaches the lead first, an
  earlier attempt at the same item is never announced again, and planner limits that resume
  by themselves raise no alert.
- Data in `/data/outputs` is a result of its own. The executor records what each run added or
  changed there (names, sizes, hashes, row counts, short excerpts of summary and manifest
  files); item review, approval and goal review see that receipt, and a goal that delivered
  only data can finish without a repository edit. A repair with neither file changes nor new
  data is still refused (planner prompt v9).
- After an independent reviewer has rejected a run, only an independent review can pass it. A
  worker that cannot do its task ends with `VUZOL_BLOCKED: <reason>` and stops the task.
- An exhausted provider quota excludes a profile until its reset, or for 30 minutes to 4 hours
  when the reset is unknown, instead of until the next configuration change. The task stays
  queued, says when it continues and resumes by itself.
- A finished server operation wakes the lead to read its output and propose the next step
  (prompt v27).
- Detached runs: the lead can start a long job in its own container
  (`start_detached_run`, `resume_detached_run`, `cancel_detached_run`; prompt v28) that
  outlives agent turns, executor restarts and deploys. The program reports progress in a JSON
  file; one self-updating card in the topic shows it with a stop button. A stall limit is
  separate from the total limit, the lead wakes only on a milestone, an error spike or the
  end, and an ended run continues from the checkpoint it declared. One active run per project;
  other tasks see `/data/outputs` read-only meanwhile. Runs have no network access.
- Plan items have a `work_kind` that decides what proves them (planner prompt v10, lead prompt
  v29). `code` is the default and unchanged. `data` and `experiment` need files the system saw
  written to `/data/outputs` or a completed detached run, `ops` a recorded server operation; a
  commit or a worker's word is no substitute, and a missing proof goes back for repair
  (`validation_proof_missing`). Results without a repository change need no code review. An
  `ops` item runs no worker, and the lead can start it only after its operation succeeded.
  Plan cards name the kind. A detached run that ends after the code was applied reopens the
  goal review.
- External billed compute (Hugging Face Jobs), off by default. A lead proposes one job
  (`propose_compute_job`, `cancel_compute_job`; prompt v30) with hardware, egress profile,
  secret names, spend cap and time limit; it starts only after the owner presses «✅ Запустить»
  on its card, and the database refuses any other start. It then is an ordinary detached run:
  same card, stop button and wakeups. The job is stopped when the estimated cost reaches the
  cap, and carries a timeout of its own that the cap can pay for. Files come home with their
  sha256. Hugging Face cannot restrict a job's network, so a profile's hosts are declared, not
  enforced, inside a job; the server must accept that explicitly (`accept_unenforced_egress`).
- Every project lead sees the connected servers (`node_inventory`, `read_node_inventory`; prompt
  v31, planner prompt v11) with reachability and worker profiles, and no access details.
- Server operations on a node (`remote_*`): node, service, WireGuard and firewall status, disk
  cleanup, and a restart with a configuration check before and a health probe after. Any project
  may propose them, and `ops` plan items work there too; operations on the Vuzol server stay with
  the `vuzol` project. The card names the risk, the check and the rollback. They need a separate
  SSH key on the host ([setup](../deploy/production/README.md)). Keys and tokens are removed
  from every operation's output.
- An unreadable review is redone once and then goes to the fallback reviewer; a repair after
  an empty repair still sees the review it must satisfy.

## 2026-12-23

- Project leads on Claude CLI can call their read tools natively over MCP inside one
  session (`project_lead.native_read_tools`, off by default). Other providers, and Claude
  when the read server is unavailable, keep the JSON tool rounds.
- The `vuzol` project lead can propose allowlisted server operations (`propose_server_op`).
  The owner confirms each one with a button; a host runner executes it and posts the result
  (prompt v25).

## 2026-11-09

- Project leads: unreadable answers are redone and then fall back to another model; a
  separate request goes into the topic's task queue and starts when the current goal
  ends; an owner message fenced out mid-turn is redelivered; controls such as «держи на
  паузе» never enter the goal scope (prompt v22); a nightly pass merges and prunes each
  project notebook.
- Assistant topic, private inbox and an optional public-source monitor run in the
  interpreter. Long replies use rich messages with a plain fallback.
- Remote execution nodes: Pi model calls and Pi coding steps can run on another machine's
  Docker through a forwarded socket; the worktree is copied there and back.
- Codex task workers can use allowlisted remote MCP servers; `/model` offers a project only
  CLI profiles its network policy allows.
- Cleanup: about 2,400 lines of unreachable code, the old production deployer and 14 stale
  handoff documents removed; orphaned proxy networks are reaped; CI installs the `mcp` extra.

## 2026-08 – 2026-10 (undated)

- replaced dense project-lead Telegram state dumps with compact, safely formatted
  status/question/result cards; `/lead_goal` and `/lead_details` expose the full
  source and canonical details through the same owner-authorized command boundary.
  Completed-without-evidence is not green. Successful commands no longer duplicate
  their durable state card. Long formatted notices reuse the existing sequential
  delivery/fallback protocol without automatically resending ambiguous sends.
  Added offline rendered previews and ingress/delivery regressions; no migration,
  execution-policy change, provider call or production deployment is included;
- moved the independent code reviewer off the shared DeepSeek planner profile onto a
  dedicated `openrouter-mimo-reviewer-prod` OpenRouter profile (`xiaomi/mimo-v2.5`,
  reasoning effort `low`, its own `VUZOL_OPENROUTER_REVIEWER_API_KEY` credential
  reference, unchanged 8,000-token output bound). The DeepSeek profile keeps its
  model-level 8,000-token routing bound while planner output remains budgeted at
  3,000 tokens through `HardLimits`. API profiles now map `model_reasoning_effort`
  onto the OpenRouter unified `reasoning.effort` hint, and the MVP readiness check
  pins both role profiles;
- hardened the managed runtime preview (ADR-0010): `publish_preview` no longer
  executes project code inside the retained worktree. The approved
  `result_commit` is exported with `git archive` into a disposable per-run
  runtime directory (bounded by `VUZOL_PREVIEW_EXPORT_MAX_BYTES` and
  `VUZOL_PREVIEW_EXPORT_MAX_FILES`, traversal-safe unpacking, staging plus
  atomic replace), and the preview process starts through a standalone
  Landlock confinement wrapper whose only writable path is that per-run
  directory. Confinement fails closed with dedicated blocked categories
  (`preview_confinement_unavailable`, `preview_materialization_failed`,
  `preview_export_too_large`) instead of falling back to an unconstrained
  spawn; replacement previews and publisher startup remove orphaned runtime
  state. Fixes the `three-body-problem` preview failure where a service
  writing next to its own files exited with ENOENT under the publisher
  sandbox;
- added `coding.v4` dependency provisioning: Python and Node manifests are normalized into
  hash-bound requests, a separate Telegram approval authorizes controlled-registry resolution, and
  the rootless builder stores immutable per-project environments which later agent, validation and
  artifact sandboxes mount read-only instead of downloading packages for every task;
- added a root-shipped source catalogue and content-addressed downloader for pinned Go, Node,
  Gradle and Java archives. Downloads begin only after the existing installation approval, enforce
  exact HTTPS hosts/redirects, byte size and SHA-256, and are reused from a non-writable cache;
- added project-scoped `/source` registration for user-trusted custom dependencies. Python and Node
  Git sources require an exact 40-character commit; Python HTTPS artifacts require SHA-256. The
  persisted user provenance is bound into the dependency approval and can be explicitly revoked;
- generalized `coding.v3` two-stage stack authorization: plan approval records the environment but
  missing tools require a separate hash-bound Telegram approval; the default-off manifest-driven
  installer can install any reviewed offline archive toolchain without a code change, records a
  validated immutable receipt, rejects unsafe or changed archives, and exposes only the approved
  commands and environment paths read-only in artifact sandboxes;
- added `coding.v2` trusted non-web artifact production: approved bounded commands run without a
  shell in the pinned offline validation sandbox, rootless worktree access is leased and revoked,
  tracked source mutation fails closed, APK/package files and JSON acceptance reports are stored
  privately, and immutable result approvals expose hash-bound artifact evidence; `coding.v1` remains
  registered for in-flight compatibility;
- added versioned project environment contracts: plan approval now atomically versions explicit
  Stack changes instead of inferring a permanent stack from the first project message; imported
  projects receive conservative discovery, capability preflight fails closed with `Needs setup`,
  non-web result evidence is typed, and Node.js services can use a managed test preview;
- added `/import` intake for existing public GitHub repositories. Imported projects are cloned by
  the privileged provisioner, retain their remote default branch, receive conservative validation
  and deployment defaults, and never expose Git credentials or arbitrary host paths to workers;
- completed the default-off Project Discussions and Work Packages candidate: fenced discussion
  plans can be edited and separately approved, then a deterministic materializer creates canonical
  Tasks sequentially through the existing workflow dispatcher; terminal evidence advances exactly
  one item, failures pause, and retry remains limited to evidence-gated BLOCKED work. The worker
  consumer is feature-flagged off by default; no production enablement is claimed;
- added the default-off B3 restore path: authenticated encrypted-package verification, isolated target
  preflight, supervised `pg_restore`, lock/empty-target safety hooks, and `vuzol-backup restore`;
  dry-run is default and APPLY still requires both configuration permission and explicit
  partial-PostgreSQL acknowledgement; no timer or production restore was enabled;
- rebuilt and repinned the offline validation image for the B2 cryptography lockfile; its
  build-time audit found no known vulnerabilities across 74 locked packages;
- added backup B2 manual local encrypted PostgreSQL capture (partial manifests, chunked AES-GCM, capture_cli_permitted default false, no timer/sink/restore);
- corrected S10-3a disk-pressure review findings: PostgreSQL coverage for
  `claim_routed_step` (no lease/attempt/budget under low disk; claim resumes after
  free space returns), rate-limited claim-time `ops.disk_pressure.deferred` logs
  without path leakage, and fail-closed HEAVY claims when `settings` is omitted
  (explicit `min_free_bytes=0` remains the off switch);
- added S10-3a disk low-watermark gate for **new heavy** work: optional
  `VUZOL_DISK_PRESSURE__MIN_FREE_BYTES` (default `0` = disabled) measured via
  injectable `statvfs` on configured paths or worktree/artifact roots; HEAVY
  claims are skipped without attempt/budget burn; worktree prepare re-checks and
  requeues with `disk_pressure` (attempt refunded). Control/light/recovery/retention
  paths are not blocked by the gate;
- corrected backup foundation isolation guards (F1–F5): resolve missing-leaf paths through real parents, default PostgreSQL port identity, explicit drill DB naming, broader secret-value scan (postgres://, Bearer/JWT), token-boundary field names; also partial manifests, UTC-aware timestamps, socket/driver DSN variants, and strict canonical JSON;
- added Step 10 backup foundation (B1): typed `backup-manifest.v1` models, pure
  load/store/hash helpers, fail-closed restore path and isolated-DSN guards, and
  `BackupSettings` defaulting to `enabled=false` (no capture/crypto/CLI yet);
- added a default-dry-run retention CLI for expired managed worktrees and artifacts with bounded
  batches, advisory locking, crash-recoverable intent/external/finalize phases, protected-runtime
  rechecks, shared-content handling, and orphan quarantine; the checked-in apply service/timer are
  templates only and are not installed or enabled by this release;
- rebuilt and repinned the offline validation image so its attested `pyproject.toml` includes the
  new retention CLI entrypoint; the locked dependency set is unchanged and the image build audit
  found no known vulnerabilities;
- added a narrow approval-visible warning when a docs-only or explicitly named single-file request
  produces an unmentioned new executable, script, build, or CI path; warnings use measured Git
  additions, remain non-blocking, and are carried in hash-bound review evidence;
- separated provider-reported local checks from authoritative Vuzol validation: bounded
  `agent_checks` claims now survive finalization and appear in approval/completion projections
  under an explicit untrusted label, while only independently measured trusted gates can unlock
  approval and apply;
- made production readiness fail closed when the managed source mirror has a ref with an incomplete
  reachable Git object graph; ref equality alone no longer hides missing trees or commits;
- rebuilt and repinned the provider sandbox with the minimal Grok iteration toolchain: Git and
  GNU Make are present, Python remains absent, and CI now verifies the non-root/read-only/no-socket
  image contract;
- aligned the Grok edit-report prompt with that sandbox contract: bounded Git/Make inspection and
  local checks are allowed for iteration but remain explicitly non-authoritative; Vuzol still owns
  measured staging, commit creation, and trusted validation;
- updated both production Grok subscription profiles to the current `grok-4.5` model id; the
  retired `grok-build` id made pinned `/model` tasks fail before inference;
- rebuilt and repinned the offline validation image for the R1 testing-policy inputs; the image
  contains all 71 locked packages and its build-time dependency audit found no known
  vulnerabilities;
- corrected project `/model` pin routing: pins apply only to `execute_code`/`execute_agent`,
  unresolved pins block with `project_pin_unresolved`, same-family Codex fallbacks retain
  model/effort overrides, routing decisions record bounded pin provenance, and sandbox envelope
  reuses the same override validation as the provider handler;
- added project-scoped `/model` in project topics: choose Routing (auto), Sol/Terra/Luna with
  reasoning effort, or Grok as the durable default coding executor for that project; pinned
  selection is enforced by routing with same-family fallbacks only and claim-time model/effort
  overrides for the Codex sandbox transport;
- planner handoff corrections: assess plan usability before success health/usage accounting,
  persist retry diagnostics only for plan steps, select plan provenance deterministically, use
  dedicated `planner_handoff_fenced` failures, require `ProviderResultStatus.SUCCEEDED`, and document
  `infrastructure.v1` plans as approval/human context only (no automatic privileged provider consumer);
- connected validated planner results into executor `ProviderRequest.context`: non-empty completed
  plans are bounded and redacted before handoff; empty or `finish_reason=length` plan output is no
  longer marked successful and records a retryable/terminal reason; no-plan workflows still run;
  orchestration planner traces report actual handoff state;
- hardened scaffold→code detection: scaffold is the no-op `make test` recipe and/or the exact
  `# vuzol-scaffold-gate: true` line (not a raw substring); removing only the marker or adding
  `make lint` no longer unlocks product code; a real `make test` recipe is allowed even when a
  prose comment mentions the marker string;
- classification fixes: `requirements*.txt` / `constraints*.txt` are product; structured docs under
  `docs/` (json/yaml/toml) stay docs-only; pure data (csv/tsv/…) does not alone force a real gate;
- restored behavioral coverage-floor tests (precision-6 fail-under and non-zero pytest status);
- added durable bounded orchestration traces to the Telegram `Система` topic: semantic-interpreter
  messages expose the raw and policy-effective TaskDraft plus call measurements, while planner
  messages expose attempts, model, token usage/limit, finish reason, output, and prominent empty or
  truncated-result warnings; planner traces report actual handoff state;
- adopted a risk-based testing policy (`docs/TESTING.md`) with a temporary platform coverage floor;
  managed projects use a scaffold gate instead of inheriting the platform bar;
- provisioned managed projects now scaffold a green `Makefile` `test` target for empty/docs-only
  repos, with a machine-readable scaffold marker that validation rejects once executable code lands
  without a real project gate;
- split oversized test modules into domain-scoped files under `tests/unit/{providers,experiments,
  interpretation,deploy,execution}/` and matching integration packages so suites stay cohesive
  instead of multi-thousand-line grab-bags;

- made production readiness fail closed when the Compose interpreter is stopped or still serves an
  older semantic prompt than the deployed source, preventing stale routing images from passing a
  code-only rollout;
- fixed imperative project modifications such as «Доработай» and «Добавь» being misclassified as
  read-only architecture; terminal reports now keep only bounded implementation facts, prefer the
  executor result over mechanical-review prose, and show the actual worker model in both the
  project topic and «История»;
- added terminal task outcome reports across the project topic and «История»: successful tasks now
  show a bounded implementation report and trusted checks, while failed or blocked tasks show the
  exact stage and persisted reason; blocked tasks retain their canonical recovery meaning but no
  longer remain in task affinity or the active «Статус проектов» dashboard;
- rebuilt and repinned the offline validation image against the current attested `pyproject.toml`
  and unchanged lockfile so production readiness can validate the active CLI entrypoint set;
- updated the fail-closed MVP readiness check to follow the authoritative `origin/main`
  deployment branch and the active planner/reviewer policy instead of retired Step 09A assumptions;
- added a required one-line `task_summary` to the semantic interpreter contract and surfaced it in
  project task cards, the active-project dashboard, and completion history while preserving a
  separate implementation-result summary and compatibility with persisted pre-1.4 drafts;
- enabled **independent model review** for high/privileged coding results: after mechanical
  gates, a model-only reviewer/planner profile returns a structured pass/warn/block verdict
  over a truncated read-only diff bundle (no sandbox, no host secrets beyond the API credential).

## 2026-07-16 — Step 09 validation, mechanical review, and approvals

- added the production **coding.v1** post-execute chain: deterministic **validate** (Git facts,
  trusted gates, host-owned result commit), optional **mechanical review** for medium risk, and
  exact-result **approve_result** with a dedicated privileged applier;
- high/privileged risk still fails closed until an independent model reviewer is enabled;
- bound Approve/Redo/Reject cards to an immutable action envelope and the global «Апрувы» topic,
  while project status stays in the project topic and completion reports post to «История»;
- added the single editable «Статус проектов» dashboard (active tasks, model identity, subscription
  limit bars) refreshed via outbox without spam;
- codified forum pin policy: История → Статус проектов → Апрувы → Новый проект;
- stabilized registry content revisions across process starts; apply no longer fails on unrelated
  profile/model-label registry drift when delivery policy and repository identity still match;
- fixed dual dashboard outbox enqueue in one transaction (approval cards no longer roll back on
  `uq_outbox_idempotency`); recovery refunds unused LEASED claim attempts; review is retryable;
- local apply CAS-advances the target branch even when it is cleanly checked out on the managed
  primary tree (freshly provisioned projects);
- granted the mapped sandbox identity temporary writable ACL access for every regular coding run,
  not only the experimental worker-capsule path;
- completed and production-qualified the Step 08 execution boundary with a dedicated rootless
  Docker daemon, task-specific standalone Git worktrees, pinned sandbox and seccomp identities,
  controlled proxy egress, supervised processes, bounded artifacts, cleanup/reconciliation, and
  live Codex acceptance;
- added isolated Grok subscription transports and a bounded Step 09A experiment runner; Grok trust
  promotion remains experimental and incomplete;
- retained the bounded `/sol` intake as one explicit coding entry; general NL coding intake follows
  the same coding.v1 chain when interpretation classifies the task as coding.

## 2026-07-15 — Telegram forum workspace routing

- Declared stable display names for global and per-project forum topics and synchronized configured
  mappings at bot startup.
- Routed retained-result decisions into a dedicated global approvals topic while preserving the
  project status projection and removing approval controls after a persisted decision.
- Added explicit text/voice project intake, persisted bounded provisioning, initial Git repository
  and Telegram-topic creation, validated dynamic registry overlays, and fail-closed handling for an
  unknown non-idempotent topic-creation outcome.
- Added the persistent production workflow-worker unit required to move interpreted intake into
  dispatch and provisioning after host restarts.

## Earlier foundation

- added adaptive project-topic routing and a full read-only architecture-agent workflow with a
  bounded GPT-5 nano planning step, isolated repository inspection, and Telegram result delivery;
- added the narrow retained-result decision loop precursors and fail-closed MVP readiness checks;
- closed a sub-threshold coverage rounding escape with a separate six-decimal raw coverage check;
- added ADR-0007 for transactional inbox/outbox delivery and fenced leases;
- added ADR-0008 for untrusted repository, attachment, retrieved-content, and model-output boundaries;
- expanded MVP persistence, Telegram delivery, workflow recovery, sandbox, approvals, budgets, Git result lifecycle, backup, and acceptance contracts;
- added explicit ADR references to implementation steps and supply-chain checks to repository foundation.
- clarified one-time documentation bootstrap into the project repository and SSH remote setup without copying credentials.
- completed Step 01 repository foundation with Python 3.12, `uv`, typed settings, app and worker entry points, JSON logging, health endpoints, tests, security gates, and non-root Docker packaging.
- completed Step 02 configuration and registries with typed hard limits, TOML project/profile/topic models, immutable registries, scoped secret resolution, stable revisions, reload compatibility checks, and startup validation.
- added typed bounded PostgreSQL pool, timeout, and migration-lock settings as a Step 03 prerequisite.
- completed Step 03 with the canonical PostgreSQL schema, Alembic migrations, async repositories and unit of work, atomic audit transitions, inbox/outbox, approval consumption, fenced leasing, and real concurrency tests.
- completed Step 04 with authorized forum ingress, ID-based topic routing, task affinity and clarification, attachment intake policy, idempotent controls, transactional Telegram delivery, reconstructable revision-safe status cards, and a `python-telegram-bot` long-polling adapter.
- completed Step 04.1 with a dedicated Telegram delivery runtime, destination-filtered fenced outbox leases, canonical-state status and clarification dispatch, bounded retry/dead-letter/ambiguous outcomes, and an optional single-bot Compose profile.
- completed Step 05 with strict provider-neutral TaskDraft interpretation, durable attachment and voice transcription flow, replaceable OpenAI-compatible and fake adapters, repair/fallback policy, escaped semantic clarification, and a 45-fixture safety-gated evaluation harness.
- implemented the Step 08 code foundation: per-task Git worktrees, fail-closed rootless Docker preflight, non-root/read-only sandbox argv, supervised process records, content-hashed and redacted artifacts, typed no-shell Git, fenced Codex transport, dedicated executor worker, heavy queue isolation, path containment, retain/cleanup, schema, configuration, and tests.
- completed Step 06 with closed versioned workflow templates, fully materialized persisted graphs,
  interpretation disposition, audited task/run/step state machines, fenced handler outcomes,
  transactional queue/profile concurrency, durable controls, retry and expiry recovery policy, and
  drain-aware worker shutdown.
- completed Step 07 with provider-neutral model contracts, deterministic capability/health/budget
  routing, atomic routed claims and conservative budget reservations, decimal usage reconciliation,
  revision-scoped profile health, bounded fallbacks, an OpenAI-compatible model-only adapter, and
  structurally isolated Codex CLI profiles that were subsequently activated behind the completed
  Step 08 execution boundary.

- Initial architecture and MVP implementation documentation created.

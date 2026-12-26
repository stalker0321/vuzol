# Coding runtime

A project lead starts each task of an approved plan. The task compiles into a fixed
workflow (`src/vuzol/workflows/compiler.py`); each step is claimed by the service that
owns its boundary. A running executor alone does not make coding ready: every consumer
below must run. Never remove a privileged step or complete a queued step by hand to make
up for a missing service.

| Step | Consumer | Boundary |
| --- | --- | --- |
| interpret | intake | the compiled, retained task interpretation (completed at creation) |
| ensure_capabilities | applier | detected or approved environment; installation needs its own approval |
| prepare_context, finalize | worker | internal fenced completion |
| prepare_worktree | executor | isolated shallow repository; the source stays read-only |
| execute_code / execute_agent | executor (or a node lane) | routed CLI profile in a rootless sandbox under a lease; `execute_agent` is read-only, for report tasks |
| ensure_dependencies | executor | manifest inspection; installation needs its own approval |
| validate | executor | measured Git and system checks, configured trusted gates in the validation sandbox |
| review | worker or executor review lane | the retained result and validation; independent review by risk level |
| produce_artifacts, build_static | executor | declared artifacts and build, or an explicit skipped receipt (change tasks only) |
| approval | applier | the exact retained result; applies after the owner's approval or the goal's apply grant |
| publish_static | static publisher | configured publication after the result is applied, or skipped |

Report tasks (research, architecture, inspection) stop after review and approval; they
never edit the worktree.

`execute_code` for a Pi profile can run on a remote node (`execution.nodes[].provider_parallelism`,
see [Second node](SECOND_NODE.md)): the worktree is copied there and back, and an interrupted
run leaves the local worktree untouched. Codex profiles always run on this host, because their
OAuth state must have a single refresh owner.

## Detached runs

A job of hours or days is not an agent step. The lead starts it with `start_detached_run`; the
row in `detached_runs` and a container named `vuzol-detached-<id>` on the chosen machine's
Docker carry it from there (`vuzol.execution.detached_runs`, `detached_containers`).

- **Container**: the project's sandbox image, limits and hardening, no network unless the run
  has a batch profile. The code is a
  read-only export of the integration branch's commit, `/data/inputs` is read-only and
  `/data/outputs` writable. On a node the outputs are copied there first and back at the end,
  within the node's `max_copy_back_bytes`.
- **Program contract**: write `{"done": 1200, "total": 5000, "errors": 3, "checkpoint":
  "state.json", "note": "..."}` to `$VUZOL_PROGRESS_FILE` by renaming a finished temporary
  file; only `done` is required. Paths are relative to `/data/outputs`. Continue from
  `$VUZOL_CHECKPOINT` when it is set. Exit 0 only on success. On a stop the program gets
  SIGTERM and 30 seconds.
- **Limits**: a run stalls when the content of the progress file does not change for
  `stall_timeout_seconds`, and fails at `max_duration_seconds` however well it goes. Neither
  is judged from an unreachable node except the total limit.
- **Batch model** (`vuzol.execution.detached_bridge`): `batch_profile` is accepted only when an
  unfinished item of the approved plan names the same profile. The run then gets its own proxy
  container `<container>-llm` and an internal network where that proxy is the only other host.
  The program sees `VUZOL_BATCH_*` with a one-run token; the API key exists only in the proxy.
  `max_requests` (5,000 by default, at most 50,000) counts retries too. Past it the proxy answers
  402 `bridge_request_limit_exceeded`, which a program must not retry; 429 still means "slow
  down". The proxy adds up `usage` from the answers; the row and the card show requests and
  tokens, and answers without `usage` are counted apart. The proxy outlives an executor restart
  and goes with the run's container. If it dies while the program runs, the run fails.
- **Lead wakeups**: at 25, 50 and 75%, on an error spike (at least 20 new errors and 20% of the
  work since the last milestone, once per milestone band) and at the end. Never on a poll.
- **One writer**: a project has one active run. It waits until the project's coding sandboxes
  are done, and while it runs they get `/data/outputs` read-only.
- **Restarts**: the poller keeps nothing in memory that matters. A new executor finds active
  rows, adopts their containers and repeats an interrupted ending. A deploy does not wait for
  detached containers and starts no new ones while it is pending.
- **Ending**: decide the outcome, stop, collect the outputs, remove the container, then leave
  `running`. If a node stays away for 6 hours after that decision, the run ends and its card
  names the volume the data was left in. The program is stopped when the node is back; its
  container and volume stay until someone removes them.
- **Resume**: a stalled, failed or cancelled run that declared a checkpoint and whose outputs
  came home can be continued as a new linked run on the current code.

## External compute

Work that needs a GPU can run as one Hugging Face job. It is a row in `detached_runs` with
`compute_target = 'hf-jobs'`, so everything above about watching, cards, wakeups and ending
applies; `vuzol.execution.compute_runs` stands in for Docker and
`vuzol.execution.compute_targets` holds the adapter (`submit`, `status`, `logs`, `cancel`,
`fetch_artifacts`, and `find` for a job whose id was never recorded).

- **Approval**: `propose_compute_job` stores the state `proposed` and shows a card. Only the
  goal owner's button moves it to `queued`; a check constraint refuses any other start. Every
  further job needs a new proposal, and an external run cannot be resumed.
- **Spend cap**: cost is estimated as started minutes times the approved price. The run ends
  when the estimate reaches `max_spend_usd`, which is during the last minute the cap pays for.
  The job's own timeout is the shorter of `max_duration_seconds` and the time the cap buys, so
  the cap holds while Vuzol is down. A price above the approved one refuses the start. Bucket
  storage is billed separately by Hugging Face and is not part of the estimate.
- **Network**: the lead picks a named profile from `vuzol.config.egress_profiles`; there is no
  profile for the open internet. URLs in the command must be on its hosts, and the adapter's
  own downloads follow redirects only to hosts of `huggingface-read`. Hugging Face has no
  per-job network restriction, so **a running program can still reach other hosts**. The card
  says so, and no job can be proposed until `accept_unenforced_egress` is set.
- **Secrets**: the request names them (`hf_token`), the row and the card hold only names. The
  value is resolved for that one approved run at launch and sent in the job's encrypted
  `secrets`. Known values and anything shaped like a Hugging Face token are removed from logs,
  progress and errors before they are stored; a log that cannot be checked is dropped. The
  contents of result files are not scanned. The token that starts jobs is never offered to one.
- **Code and data**: the job gets a public image and a command, not the repository or
  `/data`. Its `/data/outputs` is an empty folder `vuzol/<run id>` of the configured private
  bucket. At the end the files are copied to `/data/outputs/compute-<id>` with their hashes in
  `artifacts`; the bucket keeps its copy until someone deletes it.
- **Progress**: a printed line `VUZOL_PROGRESS {"done": 3, "total": 10}`.

## Work kinds

`work_kind` of a plan item decides what finishes it. The policy is
`vuzol.leadership.work_kind`; validation applies it before the result commit and stores the
observations as `work_proof` in the validation result.

| Kind | Proof | Code review |
|---|---|---|
| `code` (default) | commit, project checks | by risk, as before |
| `data` | a non-empty file added or changed in `/data/outputs`, or a completed detached run | only if files in the repository changed |
| `experiment` | a metrics or results file there, or a completed detached run | only if files in the repository changed |
| `ops` | a succeeded server operation, with no later failed one | none; changed files are an error |

- Only system records count. An empty file, an empty SQLite database, a run that processed
  nothing or an untouched output is no proof.
- A detached run or a server operation counts when it belongs to the goal, finished after the
  current plan was created and has not proven an applied item already.
- An `ops` item has no worker step. It exists in the `vuzol` project and, where a node that
  server operations can name is connected, in every other project, for which only `remote_*`
  operations count. `start_task` is refused with `ops_proof_missing` until the operation succeeded. `data` and `experiment` items
  wait while the goal's detached run is active.

## Readiness

Production readiness checks verify running processes, not handler definitions: worker,
executor, applier, static publisher and Telegram delivery. Their registry, worktree and
artifact paths must refer to the same host state. Check each process identity and filesystem
restrictions before activation, and inspect unsettled effects and pending approvals before
the first applier activation.

Projects created before provisioning rows existed get a conservative baseline on the first
valid `ensure_capabilities` lease, from the import detector. It never picks a framework, runs
repository code, replaces an accepted revision or approves installation.

## Cards

Start, pause, resume, cancel and retry enqueue a fresh project card only on an actual change;
duplicate controls are no-ops. Step start and completion refresh the existing card under the
task revision fence even when the coarse task status does not change.

## Tests

The regression composition uses an isolated test database and temporary Git repositories with
the real capability, worktree, dependency, validation, review, artifact, publication and apply
handlers, and a fixture model edit. It proves that approval waits keep the source unchanged and
that disabled publication finishes with skipped receipts. It does not certify model quality,
invent tests for an unknown project, install dependencies or publish a website.

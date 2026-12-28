# Production deployment

Everything that runs in production is described here and nowhere else:

- `compose.yaml` — containers: postgres, telegram-ingress, telegram-delivery, interpreter,
  personal (inbox, assistant, monitor), memory-writer, worker, mcp.
- `systemd/` — host services: executor (rootless Docker sandboxes), applier, static publisher,
  project setup, OpenCode usage timer.
- `deploy.sh` — installs one commit and switches production to it.
- `vuzol-compose` — `docker compose` with the production files and env (installed to
  `/usr/local/bin`).

## Deploy and rollback

```console
sudo /srv/vuzol/repo/deploy/production/deploy.sh <commit>
```

The script builds `/opt/vuzol/releases/<sha12>` (code from `git archive`, its own frozen venv),
builds image `vuzol:<sha12>`, runs migrations, points `/opt/vuzol/current` and
`/opt/vuzol/current.env` at the release, installs the units, restarts host services and
recreates containers, then checks that everything runs. Rollback: run it with the previous
commit. Migrations are not downgraded, so they must stay compatible with the previous release.

From Telegram, the button under `/deploy` stores an approved `deploy_requests` row and writes
`/var/lib/vuzol/deploy/pending.json` (mounted into ingress alone). `vuzol-deploy-runner.timer`
runs `vuzol-deploy-runner.sh` as root every 15 seconds. It deploys only a full 40-character SHA
whose file and approved row agree, at most once per approval; a file without a row is removed
after about two minutes. A run may take 45 minutes. A deploy cut off by that limit or a reboot is
not repeated or rolled back: the next run says so in the topic, and the host needs a manual
check. `deploy.sh <commit>` needs no row and accepts any ref.

A queued deploy waits for running sandboxes but not for detached runs (`vuzol-detached-*`):
they live in Docker, and the restarted executor picks them up again.

## Server operations from Telegram

A project lead can only propose an operation from the allowlist in `vuzol.ops.server_ops`:
the `vuzol` lead all of them, every other lead only the `remote_*` ones, which run on a node.
When the owner presses «Выполнить», ingress marks the `server_op_requests` row approved and
writes `/var/lib/vuzol/ops/<id>.json` (`0700`, mounted into ingress alone).
`vuzol-ops-runner.timer` runs `vuzol-ops-runner.sh` as root every 15 seconds. It has its own
copy of the allowlist and runs a request only if the file and the approved row agree, at most
once. It takes the deploy lock, so an operation waits for a deploy and the other way round. An
operation cut off midway is reported as failed and never repeated. Storing the result also
wakes the project lead (`server_op_finished`), which reads the output and may propose the next
operation; that one needs its own button press. To add an operation or a
target, change both allowlists; a test compares them. Logs: `journalctl -u vuzol-ops-runner`.

The project's scope is checked when the operation is proposed, when the button is pressed and
again in the runner's claim. Keys and tokens are hidden before a result is stored or sent.

### Access for operations on a node

The tunnel key of a node only forwards its Docker socket, so `remote_*` operations need an
access of their own. Until it exists they end with «Доступ для операций на узле … не настроен».
Once per node, as root on this host:

```console
ssh-keygen -t ed25519 -N '' -C vuzol-node-ops -f /etc/vuzol/node-ops/id_ed25519   # first node only
ssh-keyscan -t ed25519 <host> >> /etc/vuzol/node-ops/known_hosts                 # compare the fingerprint
echo 'VUZOL_NODE_OPS_SSH=root@<host>' >> /etc/vuzol/nodes/<id>.env
```

On the node, add the public key to that user's `authorized_keys` with
`restrict,from="<address of this host>"` in front. A user other than root needs passwordless
`sudo`. This key can run anything on the node, so it stays in the `0700` directory that only
root reads; no container and no other service gets it. The runner sends a fixed script and never
text from a request. A restart checks the service's configuration first, does not touch
`tailscaled` or `ufw`, and counts as done only after two equal healthy answers over new
connections.

## Rules

- Deploy only committed code. No `PYTHONPATH` overrides, no image patching.
- No systemd drop-ins and no extra compose overlays: change these files and redeploy.
  `deploy.sh` refuses to run if drop-ins exist.
- Host units read three files, later ones overriding earlier ones:
  `/etc/vuzol/vuzol.env` (shared settings), `/etc/vuzol/<service>.env` (`executor`, `applier`,
  `static-publisher`) and `/etc/vuzol/secrets.env` (`0600`, secrets only). Put a setting in
  `vuzol.env` unless one service needs a different value. Containers take theirs from
  `compose.yaml` and `/srv/vuzol/.env`. None of these files are committed: the repository is public.
- The database password is `VUZOL_POSTGRES_PASSWORD` and `VUZOL_DATABASE_DSN` in
  `/srv/vuzol/.env`; host units read the DSN from `secrets.env`, backups from
  `/etc/vuzol/backup/restore_dsn`. Compose refuses to start without them. To rotate, run
  `ALTER ROLE vuzol PASSWORD ...` in the container, update those three files and redeploy.
  Test databases (`vuzol_test*`) belong to a separate non-superuser role `vuzol_test`.
- Account profiles live in `/var/lib/vuzol/registry/account-profiles.toml`
  (`vodkolyan:vuzol-executor 0640`). Edit it in place and keep that group: host services
  cannot read it otherwise and crash-loop. Containers bind-mount it by inode, so after an
  editor replaces the file they keep the old copy until recreated. Validate before restarting:
  `sudo vuzol-compose run --rm --no-deps -T worker python -c "from vuzol.config import
  get_runtime_configuration as g; g(validate_profile_credentials=False)"`, then recreate the
  containers and restart the host services.
- Projects created from the assistant topic: `vuzol-project-setup` (root) appends the
  project and its topic to the account-profiles overlay, copied from
  `VUZOL_PROJECT_SETUP__TEMPLATE_PROJECT_ID`. It keeps the file's owner and mode. It creates
  the repository as the repository root's owner, maps the topic and copies the template's
  model choices, then restarts the services that cache the registry once work is idle.
  `VUZOL_PROJECT_SETUP__ENABLED=true` goes in `/etc/vuzol/vuzol.env` (the unit) and as
  `VUZOL_PROJECT_SETUP_ENABLED=true` in `/srv/vuzol/.env` (the assistant's button). Without
  both, the unit idles and the assistant does not offer to create projects.
- A Codex account for Vuzol gets its own state directory
  `/var/lib/vuzol-provider-state/<id>` (owner `110000`, mode `0710`, ACL
  `u:vuzol-executor:--x`, `auth.json` `110000:vuzol-executor 0640`) and a unique
  `runtime_identity`; a home directory such as `~/.codex-c` is not readable by the executor.

## OpenCode usage export

`vuzol-opencode-usage.timer` runs about once a minute as the owner's Unix account. Its setup,
`/etc/vuzol/opencode-usage.json`, names the registry, `accounts_root`
(`/var/lib/vuzol/opencode-shared`), `usage_root` (`/var/lib/vuzol/usage-export`) and the CLI.
Every enabled Pi account of the registry whose console login is in `accounts_root/<account_id>`
gets a token-free snapshot at `usage_root/<account_id>/usage.json` (directory `2750`, file
`0640`, group `vuzol-executor`); the executor finds those files itself
(`VUZOL_SUBSCRIPTION_LIMITS__OPENCODE_USAGE_ROOT`) and rejects one that is stale (over 15
minutes), malformed or bound to another account. A new account needs only its login, once:

    /opt/vuzol/current/.venv/bin/python -m vuzol.cli.opencode_owner --account opencode-go-x -- console login

The installed OpenCode CLI stays the only refresh owner: `/usr/local/bin/opencode` is the
dispatcher from `deploy/opencode-dispatch.py`, which sends a shared login through
`vuzol.cli.opencode_owner` and so serializes interactive use and the exporter with one `flock`
per account; the exporter checks the dispatcher's SHA-256 (`owner_launcher_sha256`), so update
that after reinstalling it. Upgrading OpenCode requires rechecking the dispatcher and the pinned
store schema; until then the exporter stops with an explicit error.

## Health summary

`vuzol-health-report.timer` sends one message to the system topic every morning at 09:00:
disk use, host units and their restarts, the last backup, the OpenCode usage export and its
quota windows, runs waiting for the owner, stuck steps, waiting goals, and the last day's
failed research jobs, model calls and undelivered messages. A healthy day is one silent line.
It also names: a retention sweep missing for 26 hours, a silent ops or deploy runner (5 minutes),
a node or browser tunnel that is down, a container that is not running or is unhealthy, messages
nobody has picked up for 10 minutes, a deploy queued for over 30 minutes, an approved operation
not started within 5, and a sweep that removed nothing while the disk is over 80% full. Timers
that are not installed and tunnels that are switched off are skipped.
`vuzol-health-alert.timer` runs the same collector every 10 minutes with `--alerts-only` and a
state file under `/var/lib/vuzol-health-alert/state.json`, sending only new urgent problems
(failed units/restarts, critical disk, broken backups, stuck steps, undelivered outbox items and
everything in the list above) and a quiet recovery line once they clear.
Both services run as `vuzol-executor`, which has no access to the system Docker socket: that would
equal root. Their root `ExecStartPre` (`vuzol-container-states.sh`) writes the container states to
`/run/vuzol-health/` instead. If Docker does not answer, the daily report says the state is unknown.
`/etc/vuzol/health-report.env` (root `0600`) holds `VUZOL_TELEGRAM_BOT_TOKEN`,
`VUZOL_HEALTH_CHAT_ID` and `VUZOL_HEALTH_THREAD_ID`. To see it without sending:
`sudo systemd-run --pipe --wait -p User=vuzol-executor -p EnvironmentFile=/etc/vuzol/vuzol.env
-p EnvironmentFile=/etc/vuzol/secrets.env -p WorkingDirectory=/opt/vuzol/current
/opt/vuzol/current/.venv/bin/python -m vuzol.cli.health_report --dry-run`.

## Backups and retention

`vuzol-backup.timer` runs `vuzol-backup-run.sh` every night at about 03:30. It takes an encrypted
`pg_dump` of the database (`vuzol-backup capture`), checks that the new package decrypts
(`restore --verify-crypto`), and copies every local package to the hosts in `BACKUP_TARGETS`
(`/etc/vuzol/backup.env`). Seven packages stay in `/srv/vuzol/backups/daily`. The copies land in
`~/vuzol-backups/daily` on `vuzol-main` and the NL server. The ssh key in
`/etc/vuzol/backup` is allowed only `rrsync -wo -no-del` there: it can add packages, not read or
delete them, so old copies are not pruned remotely. Only the database is backed up, not
repositories, artifacts or `/etc/vuzol`.

The key that decrypts the packages is `/etc/vuzol/backup/kek`, with copies in
`~/vuzol-backups/kek/kek` on both target hosts. Without it the packages cannot be restored. To
restore, put a package under the staging root and run, as root with the backup environment:
`vuzol-backup restore --run-id <id> --verify-crypto`, then into an empty `vuzol_restore` database
`VUZOL_BACKUP__RESTORE_CLI_PERMITTED=true vuzol-backup restore --run-id <id> --apply
--i-understand-partial-postgres-only`. The restore DSN is `/etc/vuzol/backup/restore_dsn`.

`vuzol-retention.timer` runs `vuzol-retention --apply` every night at about 04:30 as
`vuzol-executor`. It removes worktrees of finished tasks after their retention period, deletes
expired artifacts and the encrypted invocation traces in `/srv/vuzol/runtime-journal` (older than
30 days, then the oldest above 400 MB; never those under 48 hours old or of a live process; there is
no other copy of them), and moves files with no artifact row into `/srv/vuzol/artifacts/.quarantine`
(deleted 60 days after the move). It also deletes outbox rows delivered over 90 days ago, except
those that unfinished goals, active discussions and lists redrawn in place still look up. Run
`vuzol-retention --json` without `--apply` to see what it would do.


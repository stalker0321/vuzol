#!/bin/sh
# Host side of Telegram /deploy, run by vuzol-deploy-runner.timer as root.
# Waits for running sandboxes, deploys the queued commit, rolls back on failure.
# A commit is deployed only when both the file (written by the ingress container) and its
# database row (state "approved") agree, and at most once per approval.
set -eu

REPO=${VUZOL_SOURCE_REPO:-/srv/vuzol/repo}
MANAGED_REPO=${VUZOL_MANAGED_REPO:-/srv/vuzol/repositories/vuzol-main}
PENDING=${VUZOL_DEPLOY_QUEUE_DIR:-/var/lib/vuzol/deploy}/pending.json
LOCK=${VUZOL_DEPLOY_LOCK:-/run/vuzol-deploy.lock}
INSTALLED=${VUZOL_INSTALLED_FILE:-/opt/vuzol/current/.installed}
RUNTIME=${VUZOL_EXECUTOR_RUNTIME_DIR:-/run/user/$(id -u vuzol-executor 2>/dev/null || echo 994)}
SETTLE=${VUZOL_DEPLOY_SETTLE_SECONDS:-10}

log() { echo "vuzol-deploy-runner: $*"; }

exec 9>"$LOCK"
flock -n 9 || exit 0

[ -f "$PENDING" ] || exit 0

# Remembered so that a request queued during this deploy is not deleted with it.
STAMP=$(cksum <"$PENDING")
remove_pending() {
  if [ -f "$PENDING" ] && [ "$(cksum <"$PENDING")" = "$STAMP" ]; then
    rm -f "$PENDING"
  fi
}

# The directory belongs to a container user: no symlinks, bounded size, a full SHA only.
if ! fields=$(python3 -I - "$PENDING" <<'PY'
import json
import os
import re
import sys

UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"

try:
    with os.fdopen(os.open(sys.argv[1], os.O_RDONLY | os.O_NOFOLLOW), "rb") as handle:
        content = handle.read(4097)
    if len(content) > 4096:
        raise ValueError("too large")
    data = json.loads(content)
    key, sha = data["id"], data["commit_sha"]
    if not re.fullmatch(UUID, key) or not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("bad fields")
except (OSError, ValueError, TypeError, KeyError, RecursionError):
    sys.exit(1)
print(key, sha)
PY
); then
  log "malformed $PENDING; removing it"
  remove_pending
  exit 1
fi
REQUEST_ID=${fields% *}
TARGET_SHA=${fields#* }

sql() {
  # psql quotes the :'name' variables itself; nothing is spliced into the SQL.
  timeout 60 docker exec -i repo-postgres-1 psql -U vuzol -d vuzol -qtA -v ON_ERROR_STOP=1 "$@"
}

# The state of the row, "mismatch" when it approves another commit, or "missing".
request_state() {
  sql -v id="$REQUEST_ID" -v sha="$TARGET_SHA" <<'SQL'
SELECT coalesce(
  (SELECT CASE WHEN commit_sha = :'sha' THEN state ELSE 'mismatch' END
   FROM deploy_requests WHERE id = (:'id')::uuid), 'missing');
SQL
}

# approved -> running, exactly once. Prints "claimed" when this run may deploy.
claim() {
  sql -v id="$REQUEST_ID" -v sha="$TARGET_SHA" <<'SQL'
WITH claimed AS (
  UPDATE deploy_requests SET state = 'running'
  WHERE id = (:'id')::uuid AND state = 'approved' AND commit_sha = :'sha'
  RETURNING 1
)
SELECT CASE WHEN EXISTS (SELECT 1 FROM claimed) THEN 'claimed' ELSE 'refused' END;
SQL
}

# finish <state> <message>: closes the row and tells the topic it came from, all or nothing.
finish() {
  for _try in 1 2 3; do
    if sql -v id="$REQUEST_ID" -v state="$1" -v message="$2" <<'SQL'
WITH done AS (
  UPDATE deploy_requests SET state = :'state', finished_at = now()
  WHERE id = (:'id')::uuid AND state = 'running'
  RETURNING id, chat_id, thread_id
)
INSERT INTO transactional_outbox
  (id, destination, operation_type, linked_entity_type, linked_entity_id,
   idempotency_key, payload, status, attempt_count, last_error_ambiguous, lease_generation)
SELECT gen_random_uuid(), 'telegram', 'send_message', 'chat_notice', gen_random_uuid(),
  'telegram:deploy:' || id || ':result',
  jsonb_build_object('role', 'chat_notice', 'chat_id', chat_id,
    'message_thread_id', thread_id, 'html', (:'message')::text),
  'pending', 0, false, 0
FROM done;
SQL
    then
      remove_pending
      return 0
    fi
    sleep "$SETTLE"
  done
  # The file stays: the next run reports the deploy as interrupted.
  log "$REQUEST_ID: result not stored"
}

if ! state=$(request_state); then
  log "deploy waiting: database unavailable"
  exit 0
fi
case "$state" in
  approved) ;;
  running)
    # The lock is free, so the run that claimed it was cut off (timeout, reboot).
    log "$REQUEST_ID: a previous deploy was interrupted"
    finish failed "🔴 Выкатка прервалась, результат неизвестен — нужна ручная проверка. Повторно не запускаю."
    exit 1
    ;;
  missing)
    # The approval is not committed yet, or it was rolled back.
    if [ -n "$(find "$PENDING" -mmin +2 2>/dev/null)" ]; then
      log "$REQUEST_ID: never approved, removing"
      remove_pending
    fi
    exit 0
    ;;
  *)
    log "$REQUEST_ID: not runnable ($state), removing"
    remove_pending
    exit 0
    ;;
esac

# A detached run (vuzol-detached-*) may last for days and outlives the executor: the restarted
# one finds it again, so a deploy does not wait for it.
for sock in "$RUNTIME/docker.sock" "$RUNTIME"/vuzol-node-*.sock; do
  [ -S "$sock" ] || continue
  if names=$(timeout 30 docker -H "unix://$sock" ps --format '{{.Names}}'); then
    if printf '%s\n' "$names" | grep -v -E '^(vuzol-browser$|vuzol-detached-)' | grep -q .; then
      log "deploy waiting for active sandboxes"
      exit 0
    fi
  elif [ "$sock" = "$RUNTIME/docker.sock" ]; then
    log "deploy waiting: cannot query $sock"
    exit 0
  else
    # A dead node tunnel must not hold coding paused forever.
    log "skipping unreachable node socket $sock"
  fi
done

if ! state=$(claim); then
  log "deploy waiting: database unavailable"
  exit 0
fi
if [ "$state" != claimed ]; then
  # Cancelled in the meantime; the next run settles the file.
  log "$REQUEST_ID: approval withdrawn"
  exit 0
fi

PREV_SHA=
if [ -f "$INSTALLED" ]; then
  PREV_SHA=$(cat "$INSTALLED")
fi

# The repositories belong to other users; deploy.sh inherits this setting.
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0='*'

has_target() {
  git -C "$REPO" rev-parse --verify --quiet "$TARGET_SHA^{commit}" >/dev/null
}

# Fetch as the checkout's owner so that no root-owned objects appear in it.
fetch_as_owner() {
  owner=$(stat -c %U "$REPO")
  home=$(getent passwd "$owner" | cut -d: -f6)
  runuser -u "$owner" -- env HOME="$home" git -C "$REPO" fetch --quiet --no-tags \
    --upload-pack="git -c 'safe.directory=*' upload-pack" "$@"
}

fetch_as_root() {
  git -C "$REPO" fetch --quiet --no-tags \
    --upload-pack="git -c 'safe.directory=*' upload-pack" "$@"
}

for fetch in fetch_as_owner fetch_as_root; do
  has_target && break
  "$fetch" "$MANAGED_REPO" '+refs/heads/*:refs/remotes/vuzol-managed/*' HEAD ||
    log "$fetch from $MANAGED_REPO failed"
  has_target && break
  "$fetch" origin || log "$fetch from origin failed"
done

if ! has_target; then
  log "commit $TARGET_SHA not found"
  finish failed "🔴 Выкатка не началась: коммит не найден в репозитории."
  exit 1
fi

# deploy.sh would otherwise refuse to run under the lock held here.
export VUZOL_DEPLOY_LOCK_HELD=1

if "$REPO/deploy/production/deploy.sh" "$TARGET_SHA"; then
  finish succeeded "✅ Обновление выкачено. Все сервисы работают."
  exit 0
fi

log "deploy of $TARGET_SHA failed"
message="🔴 Выкатка не прошла, откатиться не на что — нужна ручная проверка."
if [ -n "$PREV_SHA" ] && [ "$PREV_SHA" != "$TARGET_SHA" ]; then
  if "$REPO/deploy/production/deploy.sh" "$PREV_SHA"; then
    message="🔴 Выкатка не прошла проверку здоровья — выполнил автоматический откат на предыдущую рабочую версию."
  else
    log "rollback to $PREV_SHA failed"
    message="🔴 Выкатка не прошла, и откат тоже не удался — нужна ручная проверка."
  fi
fi
finish failed "$message"
exit 1

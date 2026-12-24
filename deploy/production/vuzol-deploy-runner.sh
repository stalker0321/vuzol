#!/bin/sh
# Host side of Telegram /deploy, run by vuzol-deploy-runner.timer as root.
# Waits for running sandboxes, deploys the queued commit, rolls back on failure.
set -eu

REPO=${VUZOL_SOURCE_REPO:-/srv/vuzol/repo}
MANAGED_REPO=/srv/vuzol/repositories/vuzol-main
PENDING=/var/lib/vuzol/deploy/pending.json
INSTALLED=/opt/vuzol/current/.installed
RUNTIME=/run/user/$(id -u vuzol-executor 2>/dev/null || echo 994)

log() { echo "vuzol-deploy-runner: $*"; }

exec 9>/run/vuzol-deploy.lock
flock -n 9 || exit 0

[ -f "$PENDING" ] || exit 0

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

# Remembered so that a request queued during this deploy is not deleted with it.
STAMP=$(cksum <"$PENDING")
remove_pending() {
  if [ -f "$PENDING" ] && [ "$(cksum <"$PENDING")" = "$STAMP" ]; then
    rm -f "$PENDING"
  fi
}

# The file is written by a container: accept only a plain ref and integers.
if ! fields=$(python3 -I - "$PENDING" <<'PY'
import json
import re
import sys

with open(sys.argv[1], encoding="utf-8") as handle:
    data = json.load(handle)
ref = data["commit_sha"]
pattern = r"(?![-./])(?!.*\.\.)(?!.*//)[A-Za-z0-9._/-]{1,200}(?<![./])"
if not isinstance(ref, str) or not re.fullmatch(pattern, ref):
    sys.exit(1)
print(ref)
for key in ("chat_id", "thread_id"):
    value = data.get(key)
    if value is not None and type(value) is not int:
        sys.exit(1)
    print("" if value is None else value)
PY
); then
  log "malformed $PENDING; removing it"
  remove_pending
  exit 1
fi
TARGET_SHA=$(printf '%s\n' "$fields" | sed -n 1p)
CHAT_ID=$(printf '%s\n' "$fields" | sed -n 2p)
THREAD_ID=$(printf '%s\n' "$fields" | sed -n 3p)

# Best effort: a failed notice never changes the outcome of the deploy.
notify_telegram() {
  if [ -z "$CHAT_ID" ] || [ -z "$THREAD_ID" ]; then
    return 0
  fi
  # psql quotes the :'name' variables itself; nothing is spliced into the SQL.
  docker exec -i repo-postgres-1 psql -U vuzol -d vuzol -q -v ON_ERROR_STOP=1 \
    -v chat_id="$CHAT_ID" -v thread_id="$THREAD_ID" -v message="$1" \
    -v key="deploy:$TARGET_SHA:$(date +%s)" <<'SQL' || log "telegram notice failed"
INSERT INTO transactional_outbox
  (id, destination, operation_type, linked_entity_type, linked_entity_id,
   idempotency_key, payload, status, attempt_count, last_error_ambiguous, lease_generation)
VALUES
  (gen_random_uuid(), 'telegram', 'send_message', 'chat_notice', gen_random_uuid(),
   :'key',
   jsonb_build_object('role', 'chat_notice', 'chat_id', (:'chat_id')::bigint,
                      'message_thread_id', (:'thread_id')::bigint, 'html', (:'message')::text),
   'pending', 0, false, 0);
SQL
}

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
  remove_pending
  notify_telegram "🔴 Выкатка не началась: коммит не найден в репозитории."
  exit 1
fi

# deploy.sh would otherwise refuse to run under the lock held here.
export VUZOL_DEPLOY_LOCK_HELD=1

if "$REPO/deploy/production/deploy.sh" "$TARGET_SHA"; then
  remove_pending
  notify_telegram "✅ Обновление выкачено. Все сервисы работают."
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
remove_pending
notify_telegram "$message"
exit 1

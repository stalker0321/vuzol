#!/bin/sh
# Host side of the server operations the owner approves in Telegram, run by
# vuzol-ops-runner.timer as root.
#
# A request names an operation and at most one allowlisted target. The commands are the
# ones written below: nothing from a request is ever evaluated or used as a command.
# A request runs only when both its file (written by the ingress container) and its
# database row (state "approved") agree, and it runs at most once.
set -eu

QUEUE=${VUZOL_OPS_QUEUE_DIR:-/var/lib/vuzol/ops}
LOCK=${VUZOL_DEPLOY_LOCK:-/run/vuzol-deploy.lock}
NODES_DIR=${VUZOL_NODES_DIR:-/etc/vuzol/nodes}
RELEASES=${VUZOL_RELEASES_DIR:-/opt/vuzol/releases}
COMPOSE=${VUZOL_COMPOSE:-/usr/local/bin/vuzol-compose}
SETTLE=${VUZOL_OPS_SETTLE_SECONDS:-10}

# Always the system Docker daemon, never the executor's rootless one.
unset DOCKER_HOST DOCKER_CONTEXT

log() { echo "vuzol-ops-runner: $*"; }

# The deploy's own lock: an operation never overlaps a deploy, a rollback or another run.
exec 9>"$LOCK"
flock -n 9 || exit 0

[ -d "$QUEUE" ] || exit 0

# Prints "<id> <operation> [<param>=<value>]" per request, oldest first. The directory
# belongs to a container user: no symlinks, no special files, bounded size, plain names.
requests=$(python3 -I - "$QUEUE" <<'PY'
import json
import os
import re
import stat
import sys

UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"


def parse(path, name):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > 4096:
            raise ValueError("not a small regular file")
        data = json.loads(handle.read(4097))
    if set(data) != {"id", "op_id", "params"} or data["id"] != name:
        raise ValueError("unexpected fields")
    if not re.fullmatch(r"[a-z_]{1,50}", data["op_id"]):
        raise ValueError("bad operation")
    params = data["params"]
    if not isinstance(params, dict) or len(params) > 1:
        raise ValueError("bad params")
    argument = ""
    for key, value in params.items():
        if not re.fullmatch(r"[a-z]{1,20}", key) or not re.fullmatch(r"[a-z0-9-]{1,50}", value):
            raise ValueError("bad params")
        argument = f"{key}={value}"
    return info.st_mtime, f"{name} {data['op_id']} {argument}".rstrip()


found = []
for entry in os.listdir(sys.argv[1]):
    path = os.path.join(sys.argv[1], entry)
    match = re.fullmatch(f"({UUID})\\.json", entry)
    if match is None:
        continue
    try:
        found.append(parse(path, match.group(1)))
    except (OSError, ValueError, TypeError, KeyError, RecursionError):
        print(f"vuzol-ops-runner: removing malformed {entry}", file=sys.stderr)
        try:
            os.unlink(path)
        except OSError:
            pass
for _mtime, line in sorted(found):
    print(line)
PY
)
[ -n "$requests" ] || exit 0

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

sql() {
  # psql quotes the :'name' variables itself; nothing is spliced into the SQL.
  timeout 60 docker exec -i repo-postgres-1 psql -U vuzol -d vuzol -qtA -v ON_ERROR_STOP=1 "$@"
}

# approved -> running, exactly once. Prints "claimed" or the state that prevented it.
claim() {
  sql -v id="$1" -v op="$2" -v arg="$3" <<'SQL'
WITH claimed AS (
  UPDATE server_op_requests SET state = 'running'
  WHERE id = (:'id')::uuid AND state = 'approved' AND op_id = :'op'
    AND params = CASE WHEN :'arg' = '' THEN '{}'::jsonb
      ELSE jsonb_build_object(split_part(:'arg', '=', 1), split_part(:'arg', '=', 2)) END
  RETURNING 1
)
SELECT CASE WHEN EXISTS (SELECT 1 FROM claimed) THEN 'claimed'
  ELSE coalesce((SELECT state FROM server_op_requests WHERE id = (:'id')::uuid), 'missing') END;
SQL
}

# Stores the result, closes the card, posts the output and wakes the lead, all or nothing.
finish() {
  sql -v id="$1" -v state="$2" -v icon="$3" -v verdict="$4" \
    -v output="$(cat "$WORK/plain")" -v html="$(cat "$WORK/html")" <<'SQL'
WITH done AS (
  UPDATE server_op_requests
  SET state = :'state', output = :'output', finished_at = now()
  WHERE id = (:'id')::uuid AND state = 'running'
  RETURNING id, project_id, goal_id, op_id, chat_id, thread_id, card_message_id, title
), live AS (
  -- A project has at most one live goal. The one that asked may have ended meanwhile;
  -- its successor then follows up.
  SELECT goal.id AS goal_id, done.id AS request_id, done.op_id
  FROM done JOIN managed_goals AS goal ON goal.project_id = done.project_id
  WHERE goal.lifecycle IN ('draft', 'active', 'waiting', 'paused')
), wakeup AS (
  INSERT INTO transactional_outbox
    (id, destination, operation_type, linked_entity_type, linked_entity_id,
     idempotency_key, payload, status, attempt_count, last_error_ambiguous, lease_generation)
  SELECT gen_random_uuid(), 'project_lead', 'lead_wakeup', 'managed_goal', goal_id,
    'lead:server-op:' || request_id,
    jsonb_build_object('goal_id', goal_id, 'wakeup_kind', 'server_op_finished',
      'server_op_id', request_id, 'op_id', op_id, 'op_status', :'state'),
    'pending', 0, false, 0
  FROM live
), card AS (
  INSERT INTO transactional_outbox
    (id, destination, operation_type, linked_entity_type, linked_entity_id,
     idempotency_key, payload, status, attempt_count, last_error_ambiguous, lease_generation)
  SELECT gen_random_uuid(), 'telegram', 'send_message', 'server_op_request', id,
    'telegram:server_op:' || id || ':finished',
    jsonb_build_object('role', 'project_model_picker', 'chat_id', chat_id,
      'message_thread_id', thread_id, 'message_id', card_message_id,
      'html', :'icon' || ' <b>' || title || '</b>' || chr(10) || :'verdict',
      'callback_buttons', '[]'::jsonb),
    'pending', 0, false, 0
  FROM done WHERE card_message_id IS NOT NULL
)
INSERT INTO transactional_outbox
  (id, destination, operation_type, linked_entity_type, linked_entity_id,
   idempotency_key, payload, status, attempt_count, last_error_ambiguous, lease_generation)
SELECT gen_random_uuid(), 'telegram', 'send_message', 'chat_notice', gen_random_uuid(),
  'telegram:server_op:' || id || ':result',
  jsonb_build_object('role', 'chat_notice', 'chat_id', chat_id,
    'message_thread_id', thread_id,
    'html', :'icon' || ' <b>' || title || '</b>' || chr(10) || :'verdict' || :'html'),
  'pending', 0, false, 0
FROM done;
SQL
}

# Bounds $WORK/raw: the plain tail for the database, the same tail as HTML for Telegram.
render() {
  python3 -I - "$WORK" <<'PY'
import html
import re
import sys
from pathlib import Path

work = Path(sys.argv[1])
with (work / "raw").open("rb") as handle:
    size = handle.seek(0, 2)
    handle.seek(max(0, size - 65536))
    text = handle.read().decode("utf-8", errors="replace")
text = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", text).replace("\r", "\n")
text = "".join(c for c in text if c in "\n\t" or c.isprintable()).strip()
limit = 3000
cut = text[-limit:]
while len(html.escape(cut)) > 3500:
    limit -= 200
    cut = text[-limit:]
if len(cut) < len(text):
    cut = "…\n" + cut
(work / "plain").write_text(cut, encoding="utf-8")
body = f"\n<pre>{html.escape(cut)}</pre>" if cut else ""
(work / "html").write_text(body, encoding="utf-8")
PY
}

# --- operations ---------------------------------------------------------------------

FAILED=0

show() {
  echo "▸ $1"
  shift
  timeout 300 "$@" || { echo "ошибка: код $?"; FAILED=1; }
}

# For chatty commands: the last lines only, more of them when the command failed.
brief() {
  echo "▸ $1"
  shift
  if timeout 900 "$@" >"$WORK/step" 2>&1; then
    tail -n 1 "$WORK/step"
  else
    code=$?
    tail -n 8 "$WORK/step"
    echo "ошибка: код $code"
    FAILED=1
  fi
}

disk_status() {
  show "Файловые системы" df -h -l -x tmpfs -x devtmpfs -x overlay -x squashfs
  show "Docker" docker system df
  show "Релизы" du -sh "$RELEASES"
  show "Журналы" journalctl --disk-usage
}

disk_cleanup() {
  show "Свободно до очистки" df -h --output=avail,pcent /
  brief "Образы Docker без тега" docker image prune -f
  brief "Кэш сборки" docker builder prune -f --max-used-space 500mb
  brief "Журналы" journalctl --vacuum-size=100M
  brief "Кэш пакетов apt" apt-get clean
  show "Свободно после очистки" df -h --output=avail,pcent /
}

service_status() {
  echo "▸ Службы и туннели"
  if timeout 60 systemctl list-units --all --plain --no-legend --no-pager \
    --type=service,timer 'vuzol-*' >"$WORK/step"; then
    awk '{print $1, $3, $4}' "$WORK/step"
  else
    echo "ошибка: systemctl не ответил"
    FAILED=1
  fi
  show "Контейнеры" "$COMPOSE" ps --all --format '{{.Service}} {{.State}} {{.Status}}'
}

# Prints the node's Docker version, or fails.
node_docker() {
  socket=$(sed -n 's/^VUZOL_NODE_LOCAL_SOCKET=//p' "$NODES_DIR/$1.env" 2>/dev/null | tail -n 1)
  [ -n "$socket" ] || return 1
  timeout 20 docker -H "unix://$socket" version --format '{{.Server.Version}}' 2>/dev/null
}

node_health() {
  for node in gcp vps-ua; do
    if version=$(node_docker "$node"); then
      echo "$node: Docker $version отвечает"
    else
      echo "$node: Docker не отвечает"
      FAILED=1
    fi
  done
}

restart_tunnel() {
  unit="vuzol-node-tunnel@$1.service"
  brief "Перезапуск $unit" systemctl restart "$unit"
  for _attempt in 1 2 3; do
    sleep "$SETTLE"
    if version=$(node_docker "$1") && systemctl is-active --quiet "$unit"; then
      echo "Туннель работает, Docker $version на узле отвечает"
      return
    fi
  done
  echo "Состояние службы: $(systemctl is-active "$unit" || true)"
  echo "Docker на узле не отвечает"
  FAILED=1
}

container_state() {
  id=$("$COMPOSE" ps -a -q "$1") && [ -n "$id" ] &&
    docker inspect -f '{{.State.Status}} {{.RestartCount}}' "$id"
}

restart_compose_service() {
  brief "Перезапуск $1" "$COMPOSE" restart "$1"
  before=$(container_state "$1" || true)
  sleep "$SETTLE"
  after=$(container_state "$1" || true)
  # A container that crashes at startup still reads "running" between restarts.
  case "$after" in
    "running "*) [ "$before" = "$after" ] && { echo "Контейнер работает"; return; } ;;
  esac
  echo "Контейнер не работает устойчиво: ${after:-не найден}"
  FAILED=1
}

# The host's own allowlist: a request matches one of these lines exactly or is refused.
run_op() {
  case "$1 $2" in
    "disk_status ") disk_status ;;
    "disk_cleanup ") disk_cleanup ;;
    "service_status ") service_status ;;
    "node_health ") node_health ;;
    "restart_tunnel node=gcp") restart_tunnel gcp ;;
    "restart_tunnel node=vps-ua") restart_tunnel vps-ua ;;
    "restart_compose_service service=personal") restart_compose_service personal ;;
    "restart_compose_service service=interpreter") restart_compose_service interpreter ;;
    "restart_compose_service service=worker") restart_compose_service worker ;;
    "restart_compose_service service=mcp") restart_compose_service mcp ;;
    "restart_compose_service service=telegram-ingress") restart_compose_service telegram-ingress ;;
    "restart_compose_service service=telegram-delivery") restart_compose_service telegram-delivery ;;
    "restart_compose_service service=memory-writer") restart_compose_service memory-writer ;;
    *)
      echo "Операция не входит в список разрешённых на сервере"
      FAILED=1
      ;;
  esac
}

# --- dispatch -----------------------------------------------------------------------

process() {
  file="$QUEUE/$1.json"
  if ! state=$(claim "$1" "$2" "$3"); then
    log "$1: database unavailable, retrying later"
    return 0
  fi
  case "$state" in
    claimed)
      log "$1: running $2 $3"
      FAILED=0
      run_op "$2" "$3" >"$WORK/raw" 2>&1 </dev/null || FAILED=1
      ;;
    running)
      log "$1: a previous run was interrupted"
      echo "Выполнение прервалось, результат неизвестен. Повторно не запускаю." >"$WORK/raw"
      FAILED=1
      ;;
    proposed)
      # The approval is not committed yet, or it was rolled back.
      if [ -n "$(find "$file" -mmin +10 2>/dev/null)" ]; then
        log "$1: never approved, removing"
        rm -f "$file"
      fi
      return 0
      ;;
    *)
      log "$1: not runnable ($state), removing"
      rm -f "$file"
      return 0
      ;;
  esac
  render
  if [ "$FAILED" = 0 ]; then
    set -- "$1" succeeded "✅" "Выполнено."
  else
    set -- "$1" failed "🔴" "Не выполнено или выполнено с ошибками."
  fi
  for _try in 1 2 3; do
    if finish "$@"; then
      rm -f "$file"
      log "$1: $2"
      return 0
    fi
    sleep "$SETTLE"
  done
  # The file stays: the next run reports the operation as interrupted.
  log "$1: result not stored"
}

printf '%s\n' "$requests" >"$WORK/requests"
while read -r id op arg <&3; do
  process "$id" "$op" "$arg"
done 3<"$WORK/requests"

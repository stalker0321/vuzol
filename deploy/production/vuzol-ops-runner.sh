#!/bin/sh
# Host side of the server operations the owner approves in Telegram, run by
# vuzol-ops-runner.timer as root.
#
# A request names an operation and its allowlisted targets. The commands are the ones
# written below: nothing from a request is ever evaluated or used as a command.
# The remote_* operations send the script below to a node over SSH, with a key that only
# root can read; the executor's tunnel key only forwards a socket and cannot run commands.
# A request runs only when both its file (written by the ingress container) and its
# database row (state "approved") agree, and it runs at most once.
set -eu

QUEUE=${VUZOL_OPS_QUEUE_DIR:-/var/lib/vuzol/ops}
LOCK=${VUZOL_DEPLOY_LOCK:-/run/vuzol-deploy.lock}
NODES_DIR=${VUZOL_NODES_DIR:-/etc/vuzol/nodes}
RELEASES=${VUZOL_RELEASES_DIR:-/opt/vuzol/releases}
NODE_OPS_DIR=${VUZOL_NODE_OPS_DIR:-/etc/vuzol/node-ops}
COMPOSE=${VUZOL_COMPOSE:-/usr/local/bin/vuzol-compose}
SETTLE=${VUZOL_OPS_SETTLE_SECONDS:-10}

# Always the system Docker daemon, never the executor's rootless one.
unset DOCKER_HOST DOCKER_CONTEXT

log() { echo "vuzol-ops-runner: $*"; }

# The deploy's own lock: an operation never overlaps a deploy, a rollback or another run.
exec 9>"$LOCK"
flock -n 9 || exit 0

[ -d "$QUEUE" ] || exit 0

# Prints "<id> <operation> [<param>=<value> ...]" per request, oldest first. The directory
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
    if not isinstance(params, dict) or len(params) > 2:
        raise ValueError("bad params")
    words = [name, data["op_id"]]
    for key, value in sorted(params.items()):
        if not re.fullmatch(r"[a-z]{1,20}", key) or not re.fullmatch(r"[a-z0-9@-]{1,50}", value):
            raise ValueError("bad params")
        words.append(f"{key}={value}")
    return info.st_mtime, " ".join(words)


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
# Only the vuzol project may touch this server; the others only connected nodes.
claim() {
  sql -v id="$1" -v op="$2" -v arg="$3" <<'SQL'
WITH claimed AS (
  UPDATE server_op_requests SET state = 'running'
  WHERE id = (:'id')::uuid AND state = 'approved' AND op_id = :'op'
    AND (project_id = 'vuzol' OR starts_with(op_id, 'remote_'))
    AND params = (
      SELECT coalesce(jsonb_object_agg(split_part(word, '=', 1), split_part(word, '=', 2)), '{}')
      FROM unnest(string_to_array(:'arg', ' ')) AS word
    )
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

# Hides keys and tokens in $WORK/raw and bounds it: the plain tail for the database, the
# same tail as HTML for Telegram.
render() {
  python3 -I - "$WORK" <<'PY'
import html
import re
import sys
from pathlib import Path


# Copied from src/vuzol/execution/secret_patterns.py: change them there, then run
# python -m devtools.sync_secret_patterns
# BEGIN SHARED SECRET PATTERNS
# Unmistakable formats: a diff that contains one is rejected, not only redacted.
REJECTED_SECRET_PATTERNS = (
    r"AKIA[0-9A-Z]{16}",
    r"(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})",
    # Not inside a word ("disk-..."), but right after an escape such as \n or %3D.
    r"(?:(?<![A-Za-z0-9])|(?<=\\[nrt])|(?<=%[0-9A-Fa-f]{2}))sk-[A-Za-z0-9_-]{20,}",
    r"(?P<label>(?i:authorization\s*:\s*bearer\s+))[A-Za-z0-9._~+/-]{20,}",
    # The body never runs into the next BEGIN. A key without END, or padded beyond 16 KB,
    # is hidden for 16 KB and then for as long as the text still looks like a key.
    (
        r"-----BEGIN [A-Z0-9 ]{0,40}PRIVATE KEY-----"
        r"(?:(?:(?!-----BEGIN )[\s\S]){0,16384}?-----END [A-Z0-9 ]{0,40}PRIVATE KEY-----"
        r"|(?:(?!-----BEGIN )[\s\S]){0,16384}[A-Za-z0-9+/=\\\s]*"
        r"(?:-----END [A-Z0-9 ]{0,40}PRIVATE KEY-----)?)"
    ),
)
# Hidden wherever they appear, but no reason to refuse a diff: public web keys, test
# fixtures and checksums can look the same.
SECRET_PATTERNS = (
    *REJECTED_SECRET_PATTERNS,
    # The rest of a key whose BEGIN was cut off. It starts only at the first line of a body.
    (
        r"(?:\A|(?<=[^A-Za-z0-9+/=\r\n]\n))(?:[A-Za-z0-9+/=]+[\r\n]{1,2})+"
        r"-----END [A-Z0-9 ]{0,40}PRIVATE KEY-----"
    ),
    r"AIza[A-Za-z0-9_-]{35}",
    r"hf_[A-Za-z0-9]{30,}",
    r"(?:glpat-|tskey-|xox[a-z]-)[A-Za-z0-9_-]{16,}",
    # JWT
    (
        r"(?:(?<![A-Za-z0-9_-])|(?<=\\[nrt]))"
        r"eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"
    ),
    # Telegram bot token, also as /bot<token>/ in a URL; longer runs are hashes.
    r"(?<![0-9])[0-9]{6,12}:[A-Za-z0-9_-]{35}(?![A-Za-z0-9_-])",
    # WireGuard key: 32 bytes in base64. Not sha256-... and h1:... checksums of lock files.
    (
        r"(?:(?<![A-Za-z0-9+/-])|(?<=\\[nrt]))(?<!h1:)"
        r"[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=(?![A-Za-z0-9+/=])"
    ),
    (
        r"(?P<label>(?i:authorization\\{0,3}[\"']?[ \t]*[:=][ \t]*\\{0,3}[\"']?"
        r"(?:bearer|basic|token)[ \t]+))[A-Za-z0-9._~+/=-]{8,}"
    ),
    # --token VALUE, --api-key=VALUE, "--token", "VALUE"
    (
        r"(?P<label>(?<![A-Za-z0-9-])--(?:[a-z0-9]{1,30}-){0,4}"
        r"(?:token|password|passwd|secret|(?:api|access|private)-?key|credentials?)"
        r"(?:=|[ \t]{1,8}|\\{0,3}[\"'],[ \t]?\\{0,3}[\"'])[\"']?)(?![-$<{(\[]|id=)[^\s\"'\\,]{4,}"
    ),
    # A named value, if it looks random (letters and digits): code and JSON stay intact.
    (
        r"(?P<label>(?i:(?:private|pre-?shared|secret|api|access)[ _-]?key|password|passwd"
        r"|secret|token|credentials?)\\{0,3}[\"']?[ \t]*[:=][ \t]*\\{0,3}[\"']?)"
        r"(?!(?:env|file):|/(?:etc|home|opt|root|run|srv|tmp|usr|var)/)"
        r"(?=[!#%&*+./:=?@^_~A-Za-z-]{0,80}[0-9])(?=[!#%&*+./:=?@^_~0-9-]{0,80}[A-Za-z])"
        r"[!#%&*+./:=?@^_~A-Za-z0-9-]{8,}(?![A-Za-z0-9_(\[])"
    ),
    # Password in a URL, which may itself contain / or @. host:port/path@x is not one.
    (
        r"(?P<label>://[!#-.0-9;-~]{0,256}:)(?![0-9]{1,5}/)"
        r"(?:(?!://)[!#-~]){1,1024}(?=@)"
    ),
)
# END SHARED SECRET PATTERNS


def redact(text):
    hidden = "[скрыто]"
    # WireGuard's public, private and preshared keys look the same: only a labelled public
    # key keeps its first characters, to tell the peers apart.
    text = re.sub(
        r"(?m)^([ \t]*(?:peer|public key): [A-Za-z0-9+/]{8})[A-Za-z0-9+/]{35}=", r"\1…", text
    )
    for pattern in SECRET_PATTERNS:
        text = re.sub(pattern, lambda m: (m.groupdict().get("label") or "") + hidden, text)
    # Nothing parses this text, so whatever follows a telling name goes, to the end of the line.
    named = r"(?:private|pre-?shared|secret|api|access)[ _-]?key|password|passwd|secret|token"
    return re.sub(rf"(?i)((?:{named}|credentials?)\"?\s*[:=]\s*)\S.*", rf"\1{hidden}", text)


work = Path(sys.argv[1])
with (work / "raw").open("rb") as handle:
    size = handle.seek(0, 2)
    handle.seek(max(0, size - 65536))
    text = handle.read().decode("utf-8", errors="replace")
text = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", text).replace("\r", "\n")
text = "".join(c for c in text if c in "\n\t" or c.isprintable())
if size > 65536:
    # The first line lost its beginning, and with it the label that marks a secret.
    text = text.partition("\n")[2]
text = redact(text).strip()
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
  for node in gcp vps-ua vuzol-main; do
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

# What runs on a node, as root: one action below, chosen by run_op. It never prints a unit's
# journal or command line, as both may hold secrets.
node_script() {
  cat <<'NODE'
set -u
PATH=$PATH:/usr/local/sbin:/usr/sbin:/sbin
LC_ALL=C.UTF-8
WG_HIDE_KEYS=always
export PATH LC_ALL WG_HIDE_KEYS
FAILED=0

have() { command -v "$1" >/dev/null 2>&1; }

show() {
  echo "▸ $1"
  shift
  if ! have "$1"; then
    echo "$1 на узле не установлен"
    return
  fi
  timeout 300 "$@" </dev/null 2>&1 || { echo "ошибка: код $?"; FAILED=1; }
}

docker_answers() { have docker && timeout 20 docker version >/dev/null 2>&1 </dev/null; }

units() {
  echo "▸ $1"
  if names=$(systemctl list-units --type=service --state="$2" \
    --plain --no-legend --no-pager </dev/null 2>&1); then
    printf '%s\n' "${names:-нет}" | awk '{print $1}'
  else
    echo "ошибка: systemctl не ответил"
    FAILED=1
  fi
}

node_status() {
  units "Работающие службы" running
  units "Упавшие службы" failed
  show "Время работы и нагрузка" uptime
  show "Память" free -h
  show "Диск" df -h -l -x tmpfs -x devtmpfs -x overlay -x squashfs
  echo "▸ Системный Docker"
  if docker_answers; then
    timeout 60 docker ps --format '{{.Names}} {{.Status}}' </dev/null 2>&1 || FAILED=1
  else
    echo "не установлен или не отвечает"
  fi
}

service_status() {
  show "Служба $1" systemctl show "$1" --no-pager --property=LoadState,UnitFileState \
    --property=ActiveState,SubState,Result,NRestarts,ActiveEnterTimestamp
}

cleanup() {
  show "Свободно до очистки" df -h --output=avail,pcent /
  if docker_answers; then
    show "Образы Docker без тега" docker image prune -f
    show "Кэш сборки" docker builder prune -f --max-used-space 500mb
  else
    echo "▸ Docker"
    echo "системный Docker не установлен или не отвечает, шаг пропущен"
  fi
  show "Журналы" journalctl --vacuum-size=100M
  show "Кэш пакетов apt" apt-get clean
  show "Свободно после очистки" df -h --output=avail,pcent /
}

wireguard() {
  show "WireGuard" wg show
  echo "▸ Адрес wg0"
  ip -4 addr show wg0 </dev/null 2>/dev/null || echo "интерфейса wg0 нет"
  show "Межсетевой экран" ufw status
}

firewall() {
  show "Открытые порты" ss -H -tulnp
  show "Правила ufw" ufw status verbose
}

# A broken configuration must not take down a service that still works.
config_is_valid() {
  case "$1" in
    # Its output holds the private key.
    wg-quick@wg0) wg-quick strip wg0 >/dev/null 2>&1 </dev/null ;;
    docker) [ ! -f /etc/docker/daemon.json ] || dockerd --validate >/dev/null 2>&1 </dev/null ;;
  esac
}

restart() {
  if [ "$(systemctl show "$1" --property=LoadState --value)" != loaded ]; then
    echo "Службы $1 на узле нет, ничего не сделано"
    FAILED=1
    return
  fi
  if ! config_is_valid "$1"; then
    echo "Настройки $1 не прошли проверку, перезапуск не выполнялся"
    FAILED=1
    return
  fi
  echo "До перезапуска: $(systemctl is-active "$1")"
  show "Перезапуск $1" systemctl restart "$1"
}

# One line that stays the same while the service is healthy.
probe() {
  systemctl is-active --quiet "$1" || FAILED=1
  case "$1" in
    wg-quick@wg0) wg show wg0 >/dev/null 2>&1 </dev/null || FAILED=1 ;;
    docker) docker_answers || FAILED=1 ;;
  esac
  echo "$1: $(systemctl is-active "$1"), перезапусков $(systemctl show "$1" --property=NRestarts --value)"
}

# On the last line, so that a script cut off on its way here does nothing.
main() {
  case "$1" in
    status) node_status ;;
    service) service_status "$2" ;;
    cleanup) cleanup ;;
    wireguard) wireguard ;;
    firewall) firewall ;;
    restart) restart "$2" ;;
    probe) probe "$2" ;;
    *) FAILED=1 ;;
  esac
  exit "$FAILED"
}
main "$@"
NODE
}

# node_ssh <node> <action> [<service>]: every word comes from run_op, never from a request.
node_ssh() {
  target=$(sed -n 's/^VUZOL_NODE_OPS_SSH=//p' "$NODES_DIR/$1.env" 2>/dev/null | tail -n 1)
  if [ -z "$target" ] || [ ! -f "$NODE_OPS_DIR/id_ed25519" ]; then
    echo "Доступ для операций на узле $1 не настроен: см. deploy/production/README.md"
    return 1
  fi
  if ! printf '%s\n' "$target" |
    grep -Eqx '[a-z_][a-z0-9_-]{0,31}@[A-Za-z0-9][A-Za-z0-9.:-]{0,252}'; then
    echo "VUZOL_NODE_OPS_SSH узла $1 записан неверно"
    return 1
  fi
  case "$target" in
    root@*) become="" ;;
    *) become="sudo -n " ;;
  esac
  node_script | timeout 900 ssh -T -F /dev/null -i "$NODE_OPS_DIR/id_ed25519" \
    -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=yes \
    -o UserKnownHostsFile="$NODE_OPS_DIR/known_hosts" -o ClearAllForwardings=yes \
    -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=3 \
    "$target" "${become}sh -s -- $2${3:+ $3}"
}

remote() {
  code=0
  node_ssh "$@" || code=$?
  [ "$code" = 0 ] && return
  # ssh's own code for a connection that failed or was lost.
  [ "$code" = 255 ] && echo "Нет связи с узлом $1 по SSH"
  FAILED=1
}

remote_restart() {
  remote "$1" restart "$2"
  [ "$FAILED" = 0 ] || return 0
  echo "▸ Проверка после перезапуска"
  before=""
  # Each probe is a new connection: it also shows that the node is still reachable. Two equal
  # answers in a row rule out a service that restarts in circles.
  for _attempt in 1 2 3 4; do
    sleep "$SETTLE"
    if after=$(node_ssh "$1" probe "$2" 2>&1); then
      if [ "$after" = "$before" ]; then
        echo "$after"
        echo "Служба работает"
        return
      fi
      before=$after
    else
      before=""
    fi
  done
  echo "$after"
  echo "Служба не работает устойчиво. Настройки не менялись, нужен осмотр на узле"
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
    "restart_tunnel node=vuzol-main") restart_tunnel vuzol-main ;;
    "restart_compose_service service=personal") restart_compose_service personal ;;
    "restart_compose_service service=interpreter") restart_compose_service interpreter ;;
    "restart_compose_service service=worker") restart_compose_service worker ;;
    "restart_compose_service service=mcp") restart_compose_service mcp ;;
    "restart_compose_service service=telegram-ingress") restart_compose_service telegram-ingress ;;
    "restart_compose_service service=telegram-delivery") restart_compose_service telegram-delivery ;;
    "restart_compose_service service=memory-writer") restart_compose_service memory-writer ;;
    "remote_node_status node=gcp") remote gcp status ;;
    "remote_node_status node=vps-ua") remote vps-ua status ;;
    "remote_node_status node=vuzol-main") remote vuzol-main status ;;
    "remote_service_status node=gcp service=wg-quick@wg0") remote gcp service wg-quick@wg0 ;;
    "remote_service_status node=gcp service=docker") remote gcp service docker ;;
    "remote_service_status node=gcp service=microsocks-tailscale") remote gcp service microsocks-tailscale ;;
    "remote_service_status node=gcp service=tailscaled") remote gcp service tailscaled ;;
    "remote_service_status node=gcp service=ufw") remote gcp service ufw ;;
    "remote_service_status node=vps-ua service=wg-quick@wg0") remote vps-ua service wg-quick@wg0 ;;
    "remote_service_status node=vps-ua service=docker") remote vps-ua service docker ;;
    "remote_service_status node=vps-ua service=microsocks-tailscale") remote vps-ua service microsocks-tailscale ;;
    "remote_service_status node=vps-ua service=tailscaled") remote vps-ua service tailscaled ;;
    "remote_service_status node=vps-ua service=ufw") remote vps-ua service ufw ;;
    "remote_service_status node=vuzol-main service=wg-quick@wg0") remote vuzol-main service wg-quick@wg0 ;;
    "remote_service_status node=vuzol-main service=docker") remote vuzol-main service docker ;;
    "remote_service_status node=vuzol-main service=microsocks-tailscale") remote vuzol-main service microsocks-tailscale ;;
    "remote_service_status node=vuzol-main service=tailscaled") remote vuzol-main service tailscaled ;;
    "remote_service_status node=vuzol-main service=ufw") remote vuzol-main service ufw ;;
    "remote_disk_cleanup node=gcp") remote gcp cleanup ;;
    "remote_disk_cleanup node=vps-ua") remote vps-ua cleanup ;;
    "remote_disk_cleanup node=vuzol-main") remote vuzol-main cleanup ;;
    "remote_wireguard_status node=gcp") remote gcp wireguard ;;
    "remote_wireguard_status node=vps-ua") remote vps-ua wireguard ;;
    "remote_wireguard_status node=vuzol-main") remote vuzol-main wireguard ;;
    "remote_firewall_preview node=gcp") remote gcp firewall ;;
    "remote_firewall_preview node=vps-ua") remote vps-ua firewall ;;
    "remote_firewall_preview node=vuzol-main") remote vuzol-main firewall ;;
    "remote_restart_service node=gcp service=wg-quick@wg0") remote_restart gcp wg-quick@wg0 ;;
    "remote_restart_service node=gcp service=docker") remote_restart gcp docker ;;
    "remote_restart_service node=gcp service=microsocks-tailscale") remote_restart gcp microsocks-tailscale ;;
    "remote_restart_service node=vps-ua service=wg-quick@wg0") remote_restart vps-ua wg-quick@wg0 ;;
    "remote_restart_service node=vps-ua service=docker") remote_restart vps-ua docker ;;
    "remote_restart_service node=vps-ua service=microsocks-tailscale") remote_restart vps-ua microsocks-tailscale ;;
    "remote_restart_service node=vuzol-main service=wg-quick@wg0") remote_restart vuzol-main wg-quick@wg0 ;;
    "remote_restart_service node=vuzol-main service=docker") remote_restart vuzol-main docker ;;
    "remote_restart_service node=vuzol-main service=microsocks-tailscale") remote_restart vuzol-main microsocks-tailscale ;;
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

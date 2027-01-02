#!/bin/sh
# Install and switch production to one Git commit:
#   sudo deploy/production/deploy.sh <commit>
# Rollback is the same command with the previous commit (its release is kept).
set -eu

REPO=${VUZOL_SOURCE_REPO:-/srv/vuzol/repo}
UV=${UV:-/usr/local/bin/uv}
RELEASES=/opt/vuzol/releases
UNITS="vuzol-executor.service vuzol-applier.service vuzol-static-publisher-worker.service vuzol-github-publisher.service vuzol-project-setup.service"
TIMERS="vuzol-opencode-usage.timer vuzol-backup.timer vuzol-retention.timer vuzol-health-report.timer vuzol-health-alert.timer vuzol-deploy-runner.timer vuzol-download-cleanup.timer"
KEEP=2

[ "$(id -u)" = 0 ] || { echo "run as root" >&2; exit 1; }
[ $# = 1 ] || { echo "usage: $0 <commit>" >&2; exit 1; }
SHA=$(git -C "$REPO" rev-parse --verify "$1^{commit}")
TAG=$(echo "$SHA" | cut -c1-12)
REL=$RELEASES/$TAG
IMAGE=vuzol:$TAG

# vuzol-deploy-runner.sh already holds this lock around its deploy and rollback.
if [ "${VUZOL_DEPLOY_LOCK_HELD:-}" != 1 ]; then
  exec 9>/run/vuzol-deploy.lock
  flock -n 9 || { echo "another deploy is running" >&2; exit 1; }
fi

for unit in $UNITS vuzol-opencode-usage.service vuzol-backup.service vuzol-retention.service vuzol-health-report.service vuzol-health-alert.service vuzol-deploy-runner.service vuzol-ops-runner.service; do
  if [ -d "/etc/systemd/system/$unit.d" ]; then
    echo "drop-ins found in /etc/systemd/system/$unit.d; fold them into deploy/production/systemd" >&2
    exit 1
  fi
done

for env in vuzol executor applier static-publisher backup secrets; do
  [ -f "/etc/vuzol/$env.env" ] || { echo "/etc/vuzol/$env.env is missing" >&2; exit 1; }
done

if [ ! -f "$REL/.installed" ]; then
  echo "== building release $TAG"
  rm -rf "$REL"
  mkdir -p "$REL"
  git -C "$REPO" archive "$SHA" | tar -x -C "$REL"
  (cd "$REL" && UV_PYTHON_DOWNLOADS=never UV_CACHE_DIR=/var/cache/vuzol-uv \
    "$UV" sync --frozen --no-dev --extra mcp --python /usr/bin/python3.12)
  docker build -q -t "$IMAGE" --build-arg VUZOL_BUILD_GIT_SHA="$SHA" "$REL" >/dev/null
  echo "$SHA" > "$REL/.installed"
fi

echo "== migrating database"
VUZOL_IMAGE=$IMAGE docker compose -p repo -f "$REL/deploy/production/compose.yaml" \
  --env-file /srv/vuzol/.env run --rm --no-deps worker alembic upgrade head

echo "== switching to $TAG"
echo "VUZOL_IMAGE=$IMAGE" > /opt/vuzol/current.env.new
mv /opt/vuzol/current.env.new /opt/vuzol/current.env
ln -sfn "$REL" /opt/vuzol/current.new
mv -T /opt/vuzol/current.new /opt/vuzol/current
install -m 0755 "$REL/deploy/production/vuzol-compose" /usr/local/bin/vuzol-compose
# Releases older than the runner lack it; rolling back to one keeps the installed copy.
if [ -f "$REL/deploy/production/vuzol-deploy-runner.sh" ]; then
  install -m 0755 "$REL/deploy/production/vuzol-deploy-runner.sh" /usr/local/bin/vuzol-deploy-runner.sh
fi
# The queued deploy: ingress (container UID 1000) writes it, the executor reads it.
install -d -o 1000 -g vuzol-executor -m 2775 /var/lib/vuzol/deploy
if [ -f "$REL/deploy/production/vuzol-ops-runner.sh" ]; then
  install -m 0755 "$REL/deploy/production/vuzol-ops-runner.sh" /usr/local/bin/vuzol-ops-runner.sh
fi
# Approved server operations: only ingress writes them and only the root runner reads them.
install -d -o 1000 -g root -m 0700 /var/lib/vuzol/ops
# The key and known_hosts of remote server operations; the operator puts them here (README).
install -d -o root -g root -m 0700 /etc/vuzol/node-ops

install -m 0644 "$REL"/deploy/production/systemd/*.service "$REL"/deploy/production/systemd/*.timer \
  /etc/systemd/system/
# Rolling back to a release without the ops runner before it was ever installed: no unit.
if [ -f /etc/systemd/system/vuzol-ops-runner.timer ]; then
  TIMERS="$TIMERS vuzol-ops-runner.timer"
fi
systemctl daemon-reload
systemctl enable --quiet --now $TIMERS
systemctl enable --quiet $UNITS
# The interpreter reads the owner's Google login from here (vuzol.cli.google_login).
install -d -o 1000 -g 10001 -m 0700 /var/lib/vuzol/google
# Owner 2026-11-25: the usage exporter (the owner's account) adds a directory per OpenCode
# account here; setgid keeps them readable by the executor.
install -d -o 1000 -g vuzol-executor -m 2750 /var/lib/vuzol/usage-export
# Temporary 24h file downloads written by the executor and served by Caddy.
install -d -o vuzol-executor -g vuzol-executor -m 0755 /srv/vuzol/downloads
/usr/local/bin/vuzol-compose up -d --remove-orphans --wait postgres
/usr/local/bin/vuzol-compose up -d --remove-orphans
systemctl restart $UNITS

echo "== verifying"
# A service that crashes at startup still reads "active"/"running" between
# restarts, so restart counters are checked too (2026-10-27 outage).
sleep 30
systemctl is-active $UNITS $TIMERS
for unit in $UNITS; do
  restarts=$(systemctl show -p NRestarts --value "$unit")
  [ "$restarts" = 0 ] || { echo "$unit restarted $restarts times" >&2; exit 1; }
done
for svc in $(/usr/local/bin/vuzol-compose config --services); do
  state=$(/usr/local/bin/vuzol-compose ps --format '{{.State}}' "$svc")
  image=$(/usr/local/bin/vuzol-compose ps --format '{{.Image}}' "$svc")
  id=$(/usr/local/bin/vuzol-compose ps -q "$svc")
  restarts=$(docker inspect -f '{{.RestartCount}}' "$id")
  echo "$svc $state $image restarts=$restarts"
  [ "$state" = running ] || { echo "container $svc is not running" >&2; exit 1; }
  [ "$restarts" = 0 ] || { echo "container $svc restarted $restarts times" >&2; exit 1; }
done

ls -1dt "$RELEASES"/*/.installed | tail -n +$((KEEP + 1)) | while read -r marker; do
  old=$(dirname "$marker")
  [ "$(readlink -f /opt/vuzol/current)" = "$old" ] && continue
  rm -rf "$old"
  docker rmi "vuzol:$(basename "$old")" >/dev/null 2>&1 || true
done
docker image prune -f >/dev/null
# Every release builds an image; unbounded build cache filled the disk on 2026-10-24.
docker builder prune -f --max-used-space 500mb >/dev/null
echo "== deployed $SHA"

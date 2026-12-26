#!/bin/sh
# Writes "<service> <state> <status>" per production container (tab separated) for the health
# report: vuzol-container-states.sh <file>
#
# The health units run it as root in ExecStartPre. The report itself runs as vuzol-executor,
# which must not reach the system Docker socket: access to it equals root.
set -eu

out=$1
umask 022
mkdir -p "$(dirname "$out")"
# Without fresh data there is no file, and the report says that the state is unknown.
rm -f "$out"

# Always the system Docker daemon, never the executor's rootless one.
unset DOCKER_HOST DOCKER_CONTEXT

tmp=$out.$$
trap 'rm -f "$tmp"' EXIT
timeout 20 docker ps --all \
  --filter label=com.docker.compose.project=repo \
  --filter label=com.docker.compose.oneoff=False \
  --format '{{.Label "com.docker.compose.service"}}	{{.State}}	{{.Status}}' >"$tmp"
mv "$tmp" "$out"

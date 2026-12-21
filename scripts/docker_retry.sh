#!/usr/bin/env bash
# Retry a Docker command that can fail on a transient registry error, such as a
# 5xx answer from Docker Hub while an image is pulled.
#
# Usage: scripts/docker_retry.sh docker compose -f docker-compose.yml up -d --wait
#
# DOCKER_RETRY_ATTEMPTS (default 4) and DOCKER_RETRY_DELAY (seconds, default 15)
# can be set from the environment.
set -u

if [ "$#" -eq 0 ]; then
  echo "usage: $0 <command> [args...]" >&2
  exit 2
fi

attempts="${DOCKER_RETRY_ATTEMPTS:-4}"
delay="${DOCKER_RETRY_DELAY:-15}"

attempt=1
while true; do
  "$@" && exit 0
  status=$?
  if (( attempt >= attempts )); then
    echo "docker_retry: giving up after ${attempt} attempts (exit ${status})" >&2
    exit "${status}"
  fi
  echo "docker_retry: attempt ${attempt} of ${attempts} failed with exit ${status}, retrying in ${delay}s" >&2
  sleep "${delay}"
  attempt=$((attempt + 1))
done

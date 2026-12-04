#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
export PATH="$root/.venv/bin:/usr/local/bin:/usr/bin:/bin:$PATH"
: "${ARM_SUBSCRIPTION_ID:?Set the project subscription in crontab}"
exec 9>"$root/.cron.lock"
flock -n 9 || { echo "$(date -Is) previous cycle still running"; exit 0; }
case "${1:-}" in
    ingest|bronze|silver|gold|pipeline) ;;
    *) echo "Expected ingest, bronze, silver, gold, or pipeline" >&2; exit 2 ;;
esac
ready=$(python main.py ready)
if [[ "$ready" != true ]]; then
    echo "$(date -Is) platform offline"
    exit 0
fi
echo "$(date -Is) starting $1"
python main.py maintenance "$1"
echo "$(date -Is) completed $1"

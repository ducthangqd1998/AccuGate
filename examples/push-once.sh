#!/bin/sh
set -eu

: "${BATCH_TOKEN:?set BATCH_TOKEN for the batch-jobs group}"
increment=${1:-1}
case "$increment" in
    ''|*[!0-9]*) printf '%s\n' 'increment must be a non-negative integer' >&2; exit 2 ;;
esac

printf '# HELP records_processed_total Records processed by the job.\n# TYPE records_processed_total counter\nrecords_processed_total %s\n' "$increment" |
    curl --fail-with-body --silent --show-error --max-time 10 \
        -H "Authorization: Bearer $BATCH_TOKEN" \
        -H 'Content-Type: text/plain; version=0.0.4' \
        --data-binary @- \
        "${ACCUGATE_URL:-http://127.0.0.1:9091}/api/v1/groups/batch-jobs/push"

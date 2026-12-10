#!/bin/sh
# Restore a published data snapshot before the app starts, so the startup
# prefetch finds everything already on disk and contacts no primary source.
#
#   CENSUS_SNAPSHOT_URL    https://, s3://, or file:// archive to restore
#   CENSUS_SNAPSHOT_FORCE  1 to overwrite a non-empty data dir
#
# Unset CENSUS_SNAPSHOT_URL and the app behaves exactly as before.
set -e

if [ -n "$CENSUS_SNAPSHOT_URL" ]; then
    echo "[entrypoint] restoring data snapshot from $CENSUS_SNAPSHOT_URL"
    if [ "$CENSUS_SNAPSHOT_FORCE" = "1" ]; then
        FORCE_FLAG="--force"
    else
        FORCE_FLAG=""
    fi
    # A failed restore must not block boot: the app falls back to live fetches.
    python -m tools.snapshot restore --from "$CENSUS_SNAPSHOT_URL" $FORCE_FLAG \
        || echo "[entrypoint] snapshot restore failed; falling back to live fetches"
fi

exec uvicorn main:app --host 0.0.0.0 --port 8000 --workers 1

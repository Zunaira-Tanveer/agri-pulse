#!/bin/sh
set -e

# 1) cron starts jobs with an empty environment, so save our settings to a file
printenv | grep -E '^(RABBITMQ_|POSTGRES_|STAGING_DIR|INBOX_DIR|PUSHGATEWAY)' \
  | sed "s/=\(.*\)/='\1'/; s/^/export /" > /app/env.sh

# 2) Create the cron schedule (default: every 5 minutes)
SCHEDULE="${CRON_SCHEDULE:-*/5 * * * *}"
echo "$SCHEDULE root . /app/env.sh; /usr/local/bin/python /app/ingest.py >> /proc/1/fd/1 2>&1" > /etc/cron.d/ingest
chmod 0644 /etc/cron.d/ingest

# 3) Run once right now so we do not wait 5 minutes to see data
echo "[entrypoint] first ingestion run..."
. /app/env.sh
python /app/ingest.py || echo "[entrypoint] first run had errors, cron will try again"

# 4) Keep the container alive and let cron run the job on schedule
echo "[entrypoint] cron schedule: $SCHEDULE"
exec cron -f

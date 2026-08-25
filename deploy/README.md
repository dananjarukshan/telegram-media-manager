# Single-account Render deployment

The production entry point is `python render_worker.py`. It starts at most one
Telegram worker (`worker-1`) with one Telethon profile (`account1`) and processes
one claimed target at a time. The session is never created interactively in the
container.

## Render disk and environment

Mount the persistent disk at `/var/data`, then configure:

```text
RUN_MODE=idle
BATCH_NAME=main_batch
DATA_DIR=/var/data/data
SESSION_DIR=/var/data/sessions
TEMP_DIR=/var/data/temp
EXPORT_DIR=/var/data/exports
LOG_DIR=/var/data/logs
INPUT_DIR=/var/data/input
MIN_FREE_DISK_GB=5
AUTO_JOIN_DISCOVERED=true
JOIN_COOLDOWN_SECONDS=90
JOIN_REQUEST_RECHECK_HOURS=6
```

Upload the already authenticated Telethon session as:

```text
/var/data/sessions/account1.session
```

Place the batch input at:

```text
/var/data/input/channels_to_scrape.txt
```

The shared SQLite database is created or resumed at:

```text
/var/data/data/telegram_links.db
```

Configure these secrets through Render Environment variables, never in the
image or repository:

```text
TELEGRAM_API_ID
TELEGRAM_API_HASH
B2_KEY_ID
B2_APPLICATION_KEY
B2_BUCKET_NAME
B2_ENDPOINT_URL
B2_REGION
```

`ACCOUNT1_PHONE`/`TELEGRAM_PHONE` is only needed by the local interactive
`login.py` utility. It is not required for normal Render startup.

## Run modes

`RUN_MODE=idle` creates and validates the persistent directories, makes no
Telegram or Backblaze calls, logs readiness, and waits efficiently.

After the input and authenticated session are present, switch to
`RUN_MODE=full`. Startup validates configuration, imports the input
idempotently into `BATCH_NAME`, verifies the existing session without invoking
interactive login, and starts exactly one sequential queue worker. The original
batch finishes first. The same account then alternates conservative discovered
join/recheck work with sequential scraping, atomically refreshes discovery
exports, and waits efficiently until the next approval recheck or join cooldown.
Pending administrator approvals remain durable and are revisited every
`JOIN_REQUEST_RECHECK_HOURS` while the service remains running.

`AUTO_JOIN_DISCOVERED` applies only to links found in scraped messages. Public
history is tested before any join, joins are serialized, and Telegram FloodWait
deadlines are persisted. `JOIN_COOLDOWN_SECONDS` is a conservative minimum
between new join attempts. Manually supplied targets are never auto-joined.

Regenerate all discovery exports from SQLite without resetting jobs:

```text
python export_discovered_links.py
```

Print link-free aggregate discovery/access statistics:

```text
python database_stats.py --discovery
```

SIGTERM stops new claims, cancels the current pipeline through its existing
checkpoint-safe path, releases the SQLite claim as `timeout_incomplete`, closes
Telethon, and exits after entering the safe shutdown path.

## Docker command

The image command is:

```text
python render_worker.py
```

The legacy systemd installer in this directory now enables only the account1
service and runs the same entry point.

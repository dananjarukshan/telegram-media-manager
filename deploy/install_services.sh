#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR=/home/telegramapp/telegram-media-manager
UNIT_SOURCE="$PROJECT_DIR/deploy/telegram-worker@.service"
UNIT_DESTINATION=/etc/systemd/system/telegram-worker@.service

if [[ ${EUID} -ne 0 ]]; then
    echo "Run this installer with sudo; the worker services still run as telegramapp." >&2
    exit 1
fi

if ! id telegramapp >/dev/null 2>&1; then
    echo "The telegramapp system user does not exist." >&2
    exit 1
fi

if [[ ! -x "$PROJECT_DIR/.venv/bin/python" ]]; then
    echo "Missing project virtual-environment Python: $PROJECT_DIR/.venv/bin/python" >&2
    exit 1
fi

if [[ ! -f "$PROJECT_DIR/.env" ]]; then
    echo "Missing protected environment file: $PROJECT_DIR/.env" >&2
    exit 1
fi

if [[ ! -f "$UNIT_SOURCE" ]]; then
    echo "Missing systemd unit template: $UNIT_SOURCE" >&2
    exit 1
fi

install -o root -g root -m 0644 "$UNIT_SOURCE" "$UNIT_DESTINATION"
chown telegramapp:telegramapp "$PROJECT_DIR/.env"
chmod 0600 "$PROJECT_DIR/.env"
systemctl daemon-reload
systemctl enable telegram-worker@account1.service
systemctl restart telegram-worker@account1.service

echo "Installed and started the account1 Telegram worker."
echo "Check them with: $PROJECT_DIR/.venv/bin/python $PROJECT_DIR/worker_control.py status"

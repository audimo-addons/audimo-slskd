#!/usr/bin/env bash
# Run the audimo-slskd addon natively (no Docker).
#
# This is the local-only sibling of tunnel_aio. It talks to your
# slskd daemon (also local) and serves Soulseek peer-source results
# to the Tunnel native app. No libtorrent, no system deps beyond
# Python — ffmpeg is optional and used only when transcoding
# non-browser-native audio formats on the way out.

set -euo pipefail
cd "$(dirname "$0")"

if [[ ! -d .venv ]]; then
  echo "Creating venv (.venv/)..."
  python3 -m venv .venv
  .venv/bin/pip install --quiet --upgrade pip
  .venv/bin/pip install --quiet -r requirements.txt
fi

export TUNNEL_ACCESS_LOG_OK=1

ADDON_HOST="${AUDIMO_ADDON_HOST:-${TUNNEL_ADDON_HOST:-127.0.0.1}}"
echo "[run] starting audimo-slskd on http://${ADDON_HOST}:9006"

# --reload hot-restarts uvicorn on .py edits (~1 sec). Safe in
# launchd because uvicorn handles SIGTERM cleanly. The watcher
# scans only this directory; the venv is excluded.
exec .venv/bin/uvicorn server:app \
  --host "${ADDON_HOST}" \
  --port 9006 \
  --proxy-headers \
  --no-access-log \
  --reload \
  --reload-dir "$(pwd)" \
  --reload-exclude ".venv/*"
# --no-access-log: addon URLs carry secrets in path segments
# (slskd password). Per-request access logs would write those to
# ~/.tunnel/audimo-slskd.log. Disable the access log; application
# errors still go to stderr.

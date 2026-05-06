# audimo-slskd

Soulseek peer-source addon for Tunnel. **Local-only** — designed to run
on the user's own machine alongside their `slskd` daemon. Not for
hosted/multi-tenant deployment.

## Why local-only

Two reasons:

1. **slskd's terms** forbid running one daemon as a service for
   multiple users. A multi-tenant slskd would share one Soulseek
   identity across users → the network treats it as a bot, gets
   banned within days.
2. **Legal posture.** Tunnel core ships zero source-handling code.
   Hosted addons (`tunnel_aio`, `tunnel_indexers`) handle search +
   indexer aggregation + RD. Anything that talks to Soulseek runs
   on the user's machine, treated by the system the same way as
   their slskd daemon.

## Prerequisites

- A running [`slskd`](https://github.com/slskd/slskd) daemon. Most
  users install it via `brew install slskd` on macOS or run the
  Docker image. Default URL: `http://localhost:5030`.
- Python 3.11+ (the addon doesn't need libtorrent or any system
  packages — just a venv).
- `ffmpeg` is optional. The addon uses it to transcode FLAC / WAV /
  ALAC on the way out for browsers that can't play those natively.
  Without it, those files still play in Tauri's WebKit (which
  understands FLAC) but may fail in plain phone browsers. Install
  with `brew install ffmpeg`.

## Quick start (native, recommended for desktop)

```bash
# 1. Start slskd if you haven't already
slskd  # or via your launchd / systemd / Docker setup

# 2. Run audimo-slskd
cd addons/audimo_slskd
./run_native.sh
```

`run_native.sh` creates `.venv/`, installs deps, and starts uvicorn
on **port 9006**. First run takes ~10 seconds to install fastapi/
uvicorn/httpx; subsequent runs boot in under a second.

Verify it's up:

```bash
curl http://localhost:9006/manifest.json
```

You should see a JSON manifest with `id: "audimo-slskd"`.

## Run on login (launchd, macOS)

```bash
# Install the agent
cp /path/to/this/repo/addons/audimo_slskd/com.audimo.slskd.plist \
   ~/Library/LaunchAgents/

launchctl load ~/Library/LaunchAgents/com.audimo.slskd.plist
```

The addon now starts at every login and restarts on crash. Logs at
`~/.tunnel/audimo-slskd.log`.

To stop: `launchctl unload ~/Library/LaunchAgents/com.audimo.slskd.plist`

To restart after editing `server.py`:
`launchctl kickstart -k gui/$UID/com.audimo.slskd`

## Run via Docker (alternative)

If you prefer not to run a Python venv on your host:

```bash
docker run -d \
  --name audimo-slskd \
  -p 9006:9006 \
  -v ~/.slskd/downloads:/slskd-downloads \
  -v ~/Music/Tunnel:/downloads/music \
  -v ~/Audiobooks:/downloads/audiobooks \
  --restart unless-stopped \
  ghcr.io/<you>/audimo-slskd:latest
```

Or `docker compose` next to your existing slskd:

```yaml
services:
  slskd:
    image: slskd/slskd:latest
    # ... your existing slskd config

  audimo-slskd:
    image: ghcr.io/<you>/audimo-slskd:latest
    restart: unless-stopped
    ports: ["9006:9006"]
    volumes:
      - ./slskd-downloads:/slskd-downloads
      - ./music:/downloads/music
      - ./audiobooks:/downloads/audiobooks
```

The mount paths mirror what slskd writes to and what your music
library reads from. audimo-slskd needs read access to slskd's
downloads dir (so it can find completed peer transfers) and write
access to the music/audiobook output dirs (so it can move files into
your library).

## Configure inside Tunnel

1. Open Tunnel → **Addons** → **Install** → paste:
   ```
   http://localhost:9006/configure
   ```
2. Fill in the form:
   - **slskd URL** — usually `http://localhost:5030`
   - **slskd API key** — from your `slskd.yml` under
     `web.authentication.api_keys`. Or leave blank and use:
   - **slskd username / password** — what you log into the slskd
     web UI with. Defaults are `slskd` / `slskd` if you didn't
     change them.
   - **Music downloads** — where music files land permanently.
     Default `~/Music/Tunnel`. Organized as `Artist/Album/Title.ext`.
   - **Audiobook downloads** — same idea, default `~/Audiobooks`.
3. Click "Generate install URL". Copy the resulting URL (it'll look
   like `http://localhost:9006/<base64-blob>`).
4. Back in Tunnel → Addons → Install → paste the install URL.

When you search for a song now, peer results from Soulseek appear in
their own picker section.

## Configuration via env vars (deploy-time)

| Variable | Default | Purpose |
|---|---|---|
| `TUNNEL_SLSKD_DOWNLOADS` | `~/.slskd/downloads` | Where slskd writes completed transfers (the addon reads from here to locate the finished file) |
| `TUNNEL_SLSKD_MUSIC_DIR` | `~/Music/Tunnel` | Where the addon moves completed music files |
| `TUNNEL_SLSKD_AUDIOBOOK_DIR` | `~/Audiobooks` | Where audiobooks land |
| `TUNNEL_ADDON_KEY` | (unset) | Optional shared-secret gate. When set, every non-manifest request must present `X-Tunnel-Addon-Key: <value>`. Bake the same value into the install URL's `addon_key` field so Tunnel sends it automatically. |

Per-user config (slskd creds, output dirs) is baked into the
**install URL** at `/configure` time. The addon is stateless —
nothing persists between requests.

## Verifying it works

```bash
# 1. Manifest serves
curl http://localhost:9006/manifest.json | jq .id
# → "audimo-slskd"

# 2. slskd reachability (using your install URL's config segment)
curl 'http://localhost:9006/<base64>/slskd/status' | jq
# → {"enabled": true, "connected": true, "username": "...", ...}

# 3. End-to-end search
curl -X POST 'http://localhost:9006/<base64>/resolve/sources' \
  -H 'Content-Type: application/json' \
  -d '{"title":"Save That Shit","artist":"Lil Peep"}' | jq '.sources | length'
# → some number > 0 if peers are sharing the track
```

## Troubleshooting

**`slskd offline` errors when playing a peer source.**
The peer is genuinely offline. Try a different result. The picker
auto-falls-through to the next peer when one errors out.

**`slskd no_transfer_id` after enqueue.**
slskd accepted the download request but the addon couldn't find the
transfer in slskd's transfer list within ~5 seconds. Usually a
slskd version mismatch — newer builds return 201 with empty body and
the lookup logic has to scan all transfers. Check the addon log;
file an issue if you see it consistently.

**Peer-to-peer connection failures.**
slskd needs an externally-reachable port for incoming connections.
If you're behind NAT without UPnP, set `slskd.yml`'s `slsk.listen_port`
to a port you've forwarded, or accept that some peers won't be able
to send you files.

**Files don't appear in `~/Music/Tunnel/`.**
Check `~/.tunnel/audimo-slskd.log` for `move-to-library failed`
errors. Usually a permissions issue with the destination dir.

## What lives where

```
addons/audimo_slskd/
├── server.py          # FastAPI app: manifest, search, peer download, file serve
├── requirements.txt   # fastapi, uvicorn, httpx
├── run_native.sh      # launchd / dev entrypoint (creates .venv, runs uvicorn)
├── Dockerfile         # for containerized deploys
├── README.md          # this file
└── com.audimo.slskd.plist   # launchd agent (copy to ~/Library/LaunchAgents/)
```

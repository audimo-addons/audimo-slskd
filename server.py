"""audimo-slskd — Soulseek peer-source addon for Tunnel.

Designed to run on the user's own machine alongside their slskd daemon.
NOT for hosted multi-tenant deployment — slskd's terms forbid running
one daemon as a service for multiple users, and the legal posture of
"music player with built-in Soulseek" is meaningfully worse than
"music player that supports plugins."

Capabilities:
  • resolve.sources             — peer search via slskd
  • resolve.sources.stream      — same, SSE
  • resolve.stream              — enqueue + poll a peer download, emit
                                  a stream URL when bytes hit disk
  • cache.resolve               — re-resolve a saved peer track from
                                  the user's library

The slskd helpers in this file are lifted verbatim from tunnel-aio's
server.py during the addon split. tunnel-aio is now indexer-only and
ships hosted; this addon is local-only.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time as _time
import urllib.parse
from typing import AsyncGenerator

import base64

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse, Response, FileResponse, JSONResponse, HTMLResponse


# ──────────────────────────────────────────────────────────────────
# Manifest
# ──────────────────────────────────────────────────────────────────
MANIFEST = {
    "id": "audimo-slskd",
    "name": "Audimo Soulseek",
    "version": "0.1.1",
    "description": (
        "Local-only Soulseek peer-source addon. Runs alongside slskd "
        "on the user's own machine."
    ),
    "capabilities": [
        "resolve.sources",
        "resolve.sources.stream",
        "resolve.stream",
        "cache.resolve",
    ],
    "display": {
        "label": "Soulseek",
        "icon": "",
    },
    "settings_schema": [
        {
            "type": "section",
            "label": "Soulseek (slskd)",
            "description": (
                "Tunnel talks to your slskd daemon over HTTP. "
                "Run slskd on the same machine as this addon — peer "
                "downloads land on local disk and stream out from "
                "there."
            ),
            "fields": [
                {
                    "key": "slskd_url",
                    "label": "slskd URL",
                    "type": "text",
                    "placeholder": "http://localhost:5030",
                    "description": "URL of your slskd daemon's HTTP API.",
                },
                {
                    "key": "slskd_api_key",
                    "label": "slskd API key (optional)",
                    "type": "password",
                    "secret": True,
                    "description": (
                        "X-API-Key from slskd.yml under web.authentication.api_keys. "
                        "Leave blank to use username/password instead, or if slskd "
                        "has 'web.authentication.disabled: true'."
                    ),
                },
                {
                    "key": "slskd_username",
                    "label": "slskd username (optional)",
                    "type": "text",
                    "placeholder": "slskd",
                    "description": "If you didn't set an API key. Default is 'slskd'.",
                },
                {
                    "key": "slskd_password",
                    "label": "slskd password (optional)",
                    "type": "password",
                    "secret": True,
                    "description": "If you didn't set an API key. Default is 'slskd'.",
                },
            ],
        },
        {
            "type": "section",
            "label": "Storage",
            "description": "Where completed peer downloads land permanently.",
            "fields": [
                {
                    "key": "permanent_music_dir",
                    "label": "Music downloads",
                    "type": "text",
                    "placeholder": "~/Music/Tunnel",
                    "description": (
                        "Music files land here, organized as Artist/Album/Title.ext."
                    ),
                },
                {
                    "key": "audiobook_save_dir",
                    "label": "Audiobook downloads",
                    "type": "text",
                    "placeholder": "~/Audiobooks",
                    "description": (
                        "Audiobook files land here, organized as Author/Title/Title.ext."
                    ),
                },
            ],
        },
    ],
}


# ──────────────────────────────────────────────────────────────────
# App + middleware
# ──────────────────────────────────────────────────────────────────
app = FastAPI(
    title=MANIFEST["name"],
    version=MANIFEST["version"],
    docs_url="/docs" if str(os.environ.get("AUDIMO_DEBUG", "")).lower() in {"1", "true", "yes"} else None,
    redoc_url=None,
    openapi_url="/openapi.json" if str(os.environ.get("AUDIMO_DEBUG", "")).lower() in {"1", "true", "yes"} else None,
)

# ── DNS-rebinding defense + tightened CORS ───────────────────────
# Mirror of audimo-aio. See that file for the full rationale. This
# addon usually binds 127.0.0.1 — the Host check is the only line of
# defense against a rebound browser tab on a *.localhost subdomain.
import ipaddress as _ipaddress
import re as _re

_BIND_HOST = (
    os.environ.get("AUDIMO_ADDON_HOST")
    or os.environ.get("TUNNEL_ADDON_HOST")
    or "127.0.0.1"
).strip()
_REMOTE_BIND = _BIND_HOST == "0.0.0.0"
_TRUSTED_HOSTS_ENV = {
    h.strip().lower()
    for h in (os.environ.get("AUDIMO_ADDON_TRUSTED_HOSTS") or "").split(",")
    if h.strip()
}
_LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}
_REMOTE_HOST_RE = _re.compile(
    r"^([\w-]+\.)*(local|lan|home)$|^([\w-]+\.)*ts\.net$",
    _re.IGNORECASE,
)


def _strip_host_port(host_header: str) -> str:
    h = (host_header or "").strip()
    if h.startswith("["):
        idx = h.find("]")
        return h[1:idx].lower() if idx > 0 else h.lower()
    if ":" in h:
        return h.split(":", 1)[0].lower()
    return h.lower()


def _host_allowed(host_header: str) -> bool:
    h = _strip_host_port(host_header)
    if not h:
        return False
    if h in _LOOPBACK_HOSTS or h in _TRUSTED_HOSTS_ENV:
        return True
    if not _REMOTE_BIND:
        return False
    try:
        ip = _ipaddress.ip_address(h)
        return ip.is_private or ip.is_loopback
    except ValueError:
        pass
    return bool(_REMOTE_HOST_RE.match(h))


@app.middleware("http")
async def _host_allowlist(request: Request, call_next):
    if not _host_allowed(request.headers.get("host", "")):
        from fastapi.responses import JSONResponse
        return JSONResponse({"detail": "Host not allowed"}, status_code=421)
    return await call_next(request)


_CORS_EXTRA = [
    o.strip()
    for o in (os.environ.get("AUDIMO_ADDON_CORS_EXTRA") or "").split(",")
    if o.strip()
]
app.add_middleware(
    CORSMiddleware,
    allow_origin_regex=(
        r"^(https?://(localhost|127\.0\.0\.1|\[::1\])(:\d+)?"
        r"|(tauri|app)://([\w-]+\.)?localhost"
        r"|https?://([\w-]+\.)?(local|lan|home)(:\d+)?"
        r"|https?://([\w-]+\.)*ts\.net(:\d+)?)$"
    ),
    allow_origins=_CORS_EXTRA,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Optional shared-secret gate. Unset = no check (the local-default
# install path). Setting TUNNEL_ADDON_KEY locks every non-manifest
# request behind X-Tunnel-Addon-Key. This addon is intended for
# local use, so the gate is opt-in for users who expose it on a
# LAN/Tailscale interface.
_ADDON_KEY = (os.environ.get("TUNNEL_ADDON_KEY") or "").strip()


@app.middleware("http")
async def _require_addon_key(request: Request, call_next):
    if not _ADDON_KEY:
        return await call_next(request)
    if request.method == "OPTIONS":
        return await call_next(request)
    if request.url.path.endswith("/manifest.json"):
        return await call_next(request)
    presented = request.headers.get("x-tunnel-addon-key", "").strip()
    if not presented or presented != _ADDON_KEY:
        return JSONResponse({"detail": "addon key required"}, status_code=401)
    return await call_next(request)


# ──────────────────────────────────────────────────────────────────
# Constants
# ──────────────────────────────────────────────────────────────────
SLSKD_AUDIO_QUALITY_ORDER = [
    ".flac", ".alac", ".wav", ".aiff", ".m4a", ".aac",
    ".ogg", ".opus", ".mp3", ".wma",
]
SLSKD_AUDIO_EXT_SET = set(SLSKD_AUDIO_QUALITY_ORDER)
SLSKD_AUDIO_MIME = {
    "flac": "audio/flac", "alac": "audio/mp4", "wav": "audio/wav",
    "aiff": "audio/aiff", "m4a": "audio/mp4", "aac": "audio/aac",
    "ogg": "audio/ogg", "opus": "audio/opus", "mp3": "audio/mpeg",
    "wma": "audio/x-ms-wma",
}
SLSKD_BROWSER_NATIVE = {"mp3", "ogg", "opus", "m4a", "aac"}

# Where slskd writes completed peer downloads. Override via env var
# in container deploys where slskd's volume is mounted somewhere
# other than the default.
SLSKD_DOWNLOADS_DIR = os.path.realpath(os.path.expanduser(
    os.environ.get("TUNNEL_SLSKD_DOWNLOADS") or "~/.slskd/downloads"
))

# Only one slskd op at a time per addon process — slskd's API
# serializes poorly under concurrent searches/downloads.
_slskd_semaphore = asyncio.Semaphore(1)


# ──────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────
def _truthy(v) -> bool:
    if isinstance(v, bool):
        return v
    return str(v or "").strip().lower() in ("1", "true", "yes", "on")


def _sse(event: dict) -> bytes:
    return f"data: {json.dumps(event)}\n\n".encode()


_FS_BAD = re.compile(r"[\\/:*?\"<>|\x00-\x1f]")


def _safe_segment(s: str) -> str:
    s = _FS_BAD.sub(" ", (s or "").strip())
    s = re.sub(r"\s+", " ", s).strip(" .")
    return s or "Unknown"


def _organized_relpath(kind: str, title: str, artist: str, album: str, ext: str) -> str:
    """Build {Artist}/{Album}/{Title}.ext (music) or
    {Author}/{Title}/{Title}.ext (audiobook)."""
    title_s = _safe_segment(title)
    artist_s = _safe_segment(artist)
    if (kind or "").lower() == "audiobook":
        return os.path.join(artist_s, title_s, title_s + ext)
    album_s = _safe_segment(album) if album else ""
    parts = [artist_s] + ([album_s] if album_s else []) + [title_s + ext]
    return os.path.join(*parts)


_DEFAULT_MUSIC_DIR = os.environ.get("TUNNEL_SLSKD_MUSIC_DIR") or "~/Music/Tunnel"
_DEFAULT_AUDIOBOOK_DIR = os.environ.get("TUNNEL_SLSKD_AUDIOBOOK_DIR") or "~/Audiobooks"


def _permanent_music_dir(cfg: dict) -> str:
    raw = (cfg.get("permanent_music_dir") or "").strip() or _DEFAULT_MUSIC_DIR
    return os.path.realpath(os.path.expanduser(raw))


def _audiobook_save_dir(cfg: dict) -> str:
    raw = (cfg.get("audiobook_save_dir") or "").strip() or _DEFAULT_AUDIOBOOK_DIR
    return os.path.realpath(os.path.expanduser(raw))


# ── Path-segment config parser (path-segment install URL) ────────
def _parse_config_str(s: str) -> dict[str, str]:
    s = (s or "").strip()
    if not s:
        return {}
    try:
        import base64
        pad = "=" * (-len(s) % 4)
        decoded = base64.urlsafe_b64decode(s + pad).decode("utf-8")
        obj = json.loads(decoded)
        if isinstance(obj, dict):
            return {str(k): "" if v is None else str(v) for k, v in obj.items()}
    except Exception:
        pass
    return {}


def _config_from(request: Request, payload: dict | None = None) -> dict:
    """Effective config = body settings overlaid by URL path-segment
    config (URL wins)."""
    cfg: dict[str, str] = {}
    body_settings = (payload or {}).get("settings") if isinstance(payload, dict) else None
    if isinstance(body_settings, dict):
        for k, v in body_settings.items():
            cfg[str(k)] = "" if v is None else str(v)
    config_seg = request.path_params.get("config", "") if hasattr(request, "path_params") else ""
    cfg.update(_parse_config_str(config_seg))
    return cfg


# ── slskd auth ──────────────────────────────────────────────────
def _slskd_headers(api_key: str = "", jwt: str = "") -> dict:
    h = {"Content-Type": "application/json"}
    if jwt:
        h["Authorization"] = f"Bearer {jwt}"
    elif api_key:
        h["X-API-Key"] = api_key
    return h


_slskd_jwt_cache: dict[tuple[str, str], tuple[str, float]] = {}


async def _slskd_login(url: str, username: str, password: str) -> str | None:
    """Exchange username/password for a JWT. Caches for ~6 days."""
    if not (url and username and password):
        return None
    cache_key = (url, username)
    cached = _slskd_jwt_cache.get(cache_key)
    now = _time.monotonic()
    if cached and cached[1] > now:
        return cached[0]
    try:
        async with httpx.AsyncClient(timeout=8) as client:
            r = await client.post(
                f"{url}/api/v0/session",
                headers={"Content-Type": "application/json"},
                json={"username": username, "password": password},
            )
        if r.status_code != 200:
            print(f"[slskd] login HTTP {r.status_code} for user={username!r}", flush=True)
            return None
        token = (r.json() or {}).get("token", "")
        if not token:
            return None
        _slskd_jwt_cache[cache_key] = (token, now + 6 * 24 * 3600)
        return token
    except Exception as e:
        print(f"[slskd] login error: {e}", flush=True)
        return None


def _slskd_url(cfg: dict) -> str:
    return (cfg.get("slskd_url") or "").strip().rstrip("/") or "http://localhost:5030"


async def _slskd_auth_headers(cfg: dict) -> dict:
    url = _slskd_url(cfg)
    api_key = (cfg.get("slskd_api_key") or "").strip()
    if api_key:
        return _slskd_headers(api_key=api_key)
    user = (cfg.get("slskd_username") or "").strip()
    pw = (cfg.get("slskd_password") or "").strip()
    if user and pw and url:
        token = await _slskd_login(url, user, pw)
        if token:
            return _slskd_headers(jwt=token)
    return _slskd_headers()


# ── search scoring + filename matching ──────────────────────────
def _score_slskd_file(filename: str, filesize: int, title: str, artist: str,
                      free_slots: int = 0, upload_speed: int = 0) -> float:
    fn_lower = filename.lower()
    last_dot = fn_lower.rfind(".")
    if last_dot < 0:
        return -1.0
    ext = fn_lower[last_dot:]
    if ext not in SLSKD_AUDIO_EXT_SET:
        return -1.0
    try:
        fmt_score = (len(SLSKD_AUDIO_QUALITY_ORDER) - SLSKD_AUDIO_QUALITY_ORDER.index(ext)) / len(SLSKD_AUDIO_QUALITY_ORDER)
    except ValueError:
        return -1.0
    title_words = [w for w in title.lower().split() if len(w) > 2]
    title_score = sum(1 for w in title_words if w in fn_lower) / max(len(title_words), 1)
    artist_words = [w for w in artist.lower().split() if len(w) > 2]
    artist_score = sum(1 for w in artist_words if w in fn_lower) / max(len(artist_words), 1) * 0.3
    size_score = min(filesize / 50_000_000, 1.0) * 0.1
    speed_score = min(upload_speed / 1_000_000, 1.0) * 0.3
    slots_score = 0.3 if free_slots > 0 else 0.0
    return fmt_score + title_score + artist_score + size_score + speed_score + slots_score


def _slskd_filename_matches(filename: str, title: str) -> bool:
    """Leaf-filename phrase match. Tries the title both with and
    without parenthetical metadata (e.g. "(Album Version Explicit)")
    so a Spotify-shaped title matches a peer's bare filename."""
    if not title or not filename:
        return False

    def _norm(s: str) -> str:
        return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", (s or "").lower())).strip()

    f = _norm(filename)
    if not f:
        return False
    padded = f" {f} "
    full = _norm(title)
    if full and f" {full} " in padded:
        return True
    bare = _norm(re.sub(r"[\(\[][^\)\]]*[\)\]]", " ", title))
    if bare and bare != full and f" {bare} " in padded:
        return True
    return False


def _slskd_relevance(filename: str, title: str, artist: str, album: str) -> int:
    """Score-space mirror of tunnel-indexers' name-relevance scorer.
    Used so the picker can rank slskd entries comparably with
    indexer torrents when sources are merged."""
    def _norm(s: str) -> str:
        return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", (s or "").lower())).strip()

    name_norm = _norm(filename)
    title_norm = _norm(title)
    album_norm = _norm(album)
    artist_norm = _norm(artist)
    score = 0
    if title_norm and f" {title_norm} " in f" {name_norm} ":
        score += 100
    if album_norm and f" {album_norm} " in f" {name_norm} ":
        artist_tokens = set(artist_norm.split())
        album_tokens = set(album_norm.split())
        extra = album_tokens - artist_tokens
        score += 80 if extra else 30
    return score


# ── slskd search ────────────────────────────────────────────────
async def _slskd_search(slskd_url: str, auth_headers: dict, query: str,
                        artist: str, title: str) -> list[dict]:
    async with httpx.AsyncClient(timeout=45,
                                  limits=httpx.Limits(max_connections=3, max_keepalive_connections=1)) as client:
        try:
            r = await client.post(
                f"{slskd_url}/api/v0/searches",
                headers=auth_headers,
                json={"searchText": query, "fileLimit": 100, "filterResponses": False},
            )
            if r.status_code not in (200, 201):
                print(f"[slskd] search failed: {r.status_code}", flush=True)
                return []
            search_id = r.json().get("id")
        except Exception as e:
            print(f"[slskd] search error: {e}", flush=True)
            return []

        await asyncio.sleep(2)
        for _ in range(5):
            await asyncio.sleep(2)
            try:
                sr = await client.get(
                    f"{slskd_url}/api/v0/searches/{search_id}",
                    headers=auth_headers,
                )
                if sr.status_code != 200:
                    continue
                sd = sr.json()
                state = sd.get("state", "")
                if "Completed" in state or (sd.get("responseCount", 0) >= 5 and sd.get("fileCount", 0) >= 10):
                    break
            except Exception:
                continue

        candidates: list[dict] = []
        try:
            rr = await client.get(
                f"{slskd_url}/api/v0/searches/{search_id}/responses",
                headers=auth_headers,
            )
            if rr.status_code == 200:
                for response in rr.json():
                    username = response.get("username", "")
                    upload_speed = response.get("uploadSpeed", 0)
                    free_slots = response.get("freeUploadSlots", 0)
                    for f in response.get("files", []):
                        filename = f.get("filename", "")
                        filesize = f.get("size", 0)
                        fn_lower = filename.lower().strip()
                        last_dot = fn_lower.rfind(".")
                        if last_dot < 0:
                            continue
                        ext = fn_lower[last_dot:]
                        if ext not in SLSKD_AUDIO_EXT_SET:
                            continue
                        score = _score_slskd_file(filename, filesize, title, artist, free_slots, upload_speed)
                        if score < -1.5:
                            continue
                        candidates.append({
                            "username": username,
                            "filename": filename,
                            "filesize": filesize,
                            "ext": ext,
                            "upload_speed": upload_speed,
                            "free_slots": free_slots,
                            "score": score,
                        })
        except Exception as e:
            print(f"[slskd] responses error: {e}", flush=True)

        try:
            await client.delete(f"{slskd_url}/api/v0/searches/{search_id}",
                                headers=auth_headers)
        except Exception:
            pass

        candidates.sort(key=lambda x: x["score"], reverse=True)
        free = [c for c in candidates if c["free_slots"] > 0]
        queued = [c for c in candidates if c["free_slots"] <= 0]
        return (free + queued)[:10]


# ── shaping search results into source rows ─────────────────────
def _shape_sources(candidates: list[dict], title: str, artist: str, album: str) -> list[dict]:
    out = []
    for c in candidates[:10]:
        fn = c["filename"]
        short = fn.replace("\\", "/").split("/")[-1]
        if not _slskd_filename_matches(short, title):
            continue
        out.append({
            "id": f"slskd:{c['username']}:{fn}",
            "kind": "slskd",
            "is_peer": True,
            "name": short,
            "link": "",
            "link_type": "slskd",
            "info_hash": "",
            "seeders": c.get("free_slots", 0),
            "size": c["filesize"],
            "source": "Soulseek",
            "rd_cached": False,
            "score": round(c["score"], 2),
            "topic_id": "",
            "username": c["username"],
            "filename": c["filename"],
            "short_name": short,
            "ext": c["ext"],
            "free_slots": c["free_slots"],
            "upload_speed": c["upload_speed"],
            "_relevance": _slskd_relevance(fn, title, artist, album),
            "verified": True,
            "addon_id": MANIFEST["id"],
        })
    return out


# ──────────────────────────────────────────────────────────────────
# Endpoints — manifest, version, health
# ──────────────────────────────────────────────────────────────────
@app.get("/manifest.json")
@app.get("/{config}/manifest.json")
async def manifest(request: Request, config: str = ""):
    return MANIFEST


@app.get("/version")
async def version():
    return {"version": MANIFEST["version"], "id": MANIFEST["id"]}


@app.get("/health")
async def health():
    return {"status": "ok"}


# ──────────────────────────────────────────────────────────────────
# resolve.sources — peer search
# ──────────────────────────────────────────────────────────────────
@app.post("/resolve/sources")
@app.post("/{config}/resolve/sources")
async def resolve_sources(payload: dict, request: Request, config: str = ""):
    title = (payload.get("title") or "").strip()
    artist = (payload.get("artist") or "").strip()
    album = (payload.get("album") or "").strip()
    if not title:
        raise HTTPException(400, "title required")
    cfg = _config_from(request, payload)
    slskd_url = _slskd_url(cfg)
    auth = await _slskd_auth_headers(cfg)
    queries: list[str] = []
    if artist and title: queries.append(f"{artist} {title}")
    if album and artist: queries.append(f"{artist} {album}")
    if title: queries.append(title)
    candidates: list[dict] = []
    async with _slskd_semaphore:
        for q in queries:
            candidates = await _slskd_search(slskd_url, auth, q, artist, title)
            if candidates:
                break
    return {"sources": _shape_sources(candidates, title, artist, album)}


@app.post("/resolve/sources/stream")
@app.post("/{config}/resolve/sources/stream")
async def resolve_sources_stream(payload: dict, request: Request, config: str = ""):
    """SSE wrapper — emits one section event with the search results,
    then done. Same shape as the indexer addon emits."""
    title = (payload.get("title") or "").strip()
    artist = (payload.get("artist") or "").strip()
    album = (payload.get("album") or "").strip()
    if not title:
        raise HTTPException(400, "title required")
    cfg = _config_from(request, payload)

    async def gen() -> AsyncGenerator[bytes, None]:
        slskd_url = _slskd_url(cfg)
        auth = await _slskd_auth_headers(cfg)
        queries: list[str] = []
        if artist and title: queries.append(f"{artist} {title}")
        if album and artist: queries.append(f"{artist} {album}")
        if title: queries.append(title)
        candidates: list[dict] = []
        async with _slskd_semaphore:
            for q in queries:
                candidates = await _slskd_search(slskd_url, auth, q, artist, title)
                if candidates:
                    break
        sources = _shape_sources(candidates, title, artist, album)
        yield _sse({
            "type": "section",
            "indexer": "slskd",
            "label": "Soulseek",
            "icon": "",
            "sources": sources,
        })
        yield _sse({"type": "done"})

    return StreamingResponse(gen(), media_type="text/event-stream")


# ──────────────────────────────────────────────────────────────────
# resolve.stream — enqueue + poll a peer download, emit a stream URL
# ──────────────────────────────────────────────────────────────────
async def _slskd_find_local_file(short_name: str) -> str | None:
    """Walk slskd's downloads dir for a file matching `short_name`."""
    try:
        for root, _dirs, files in os.walk(SLSKD_DOWNLOADS_DIR):
            for f in files:
                if f.lower() == short_name.lower():
                    p = os.path.realpath(os.path.join(root, f))
                    if p.startswith(SLSKD_DOWNLOADS_DIR + os.sep):
                        return p
    except Exception:
        pass
    return None


async def _slskd_stream_events(source: dict, track: dict, cfg: dict, request: Request, kind: str = ""):
    slskd_url = _slskd_url(cfg)
    auth_headers = await _slskd_auth_headers(cfg)

    username = (source.get("username") or "").strip()
    filename = source.get("filename") or ""
    filesize = int(source.get("filesize") or source.get("size") or 0)
    short_name = (source.get("short_name") or
                  filename.replace("\\", "/").split("/")[-1].strip())
    ext_dot = (source.get("ext") or "").lower()
    if not ext_dot.startswith("."):
        last_dot = short_name.rfind(".")
        ext_dot = short_name[last_dot:].lower() if last_dot >= 0 else ""
    ext = ext_dot.lstrip(".")
    mime = SLSKD_AUDIO_MIME.get(ext, "audio/mpeg")
    if not username or not filename:
        yield _sse({"type": "error", "code": "bad_source",
                    "message": "slskd source missing username/filename"})
        return

    yield _sse({"type": "progress", "pct": 5, "message": f"Asking {username}…"})

    # Quick presence check — slskd's enqueue endpoint hangs for the
    # full transfer timeout when the user is offline. Previously any
    # exception here was swallowed and we'd proceed to enqueue anyway,
    # which produced a long no-op transfer for an unreachable peer.
    # Fail-fast on a real "Offline" response; only fall through to
    # enqueue when slskd itself was unreachable (no signal either
    # way) or returned a non-200 we can't interpret.
    try:
        async with httpx.AsyncClient(timeout=6) as client:
            sr = await client.get(
                f"{slskd_url}/api/v0/users/{username}/status",
                headers=auth_headers,
            )
            if sr.status_code == 200:
                presence = sr.json().get("presence", "")
                if presence == "Offline":
                    yield _sse({"type": "error", "code": "slskd_offline", "retryable": True,
                                "message": f"{username} is offline."})
                    return
            # Non-200 from a reachable slskd → upstream rejected the
            # status query (auth issue, user not in shared list).
            # Surface this so the source picker can fall through to
            # the next peer instead of hanging on enqueue.
            elif sr.status_code in (401, 403, 404):
                yield _sse({"type": "error", "code": "slskd_offline", "retryable": True,
                            "message": f"slskd can't see {username} (HTTP {sr.status_code})."})
                return
    except Exception as e:
        # slskd itself didn't answer — log + proceed to enqueue,
        # which will fail loudly if slskd is really down rather than
        # spinning on an unreachable peer forever.
        print(f"[slskd] presence check failed: {type(e).__name__}: {e}", flush=True)

    yield _sse({"type": "progress", "pct": 15, "message": f"Enqueuing from {username}…"})

    async with _slskd_semaphore:
        async with httpx.AsyncClient(timeout=30) as client:
            try:
                r = await client.post(
                    f"{slskd_url}/api/v0/transfers/downloads/{username}",
                    headers=auth_headers,
                    json=[{"filename": filename, "size": filesize}],
                )
                body_preview = r.text[:300]
                if r.status_code not in (200, 201, 204):
                    yield _sse({"type": "error", "code": "slskd_enqueue_failed", "retryable": True,
                                "message": f"slskd returned {r.status_code}: {body_preview}"})
                    return
                transfer_id = None
                try:
                    data = r.json() if body_preview.strip() else None
                except Exception:
                    data = None
                if isinstance(data, dict):
                    enq = data.get("enqueued") or data.get("succeeded") or []
                    if enq and isinstance(enq, list):
                        transfer_id = (enq[0] or {}).get("id")
                elif isinstance(data, list) and data:
                    transfer_id = (data[0] or {}).get("id")
            except Exception as e:
                yield _sse({"type": "error", "code": "slskd_enqueue_error",
                            "message": str(e)})
                return

            if not transfer_id:
                yield _sse({"type": "progress", "pct": 18,
                            "message": f"Locating transfer on {username}…"})
                for _ in range(5):
                    await asyncio.sleep(1)
                    try:
                        lr = await client.get(
                            f"{slskd_url}/api/v0/transfers/downloads/{username}",
                            headers=auth_headers,
                        )
                        if lr.status_code != 200:
                            continue
                        ldata = lr.json()
                        candidates: list[dict] = []

                        def _collect(node):
                            if isinstance(node, list):
                                for n in node:
                                    _collect(n)
                            elif isinstance(node, dict):
                                if "filename" in node and "id" in node:
                                    candidates.append(node)
                                for v in node.values():
                                    if isinstance(v, (list, dict)):
                                        _collect(v)

                        _collect(ldata)
                        for c in candidates:
                            if c.get("filename") == filename:
                                transfer_id = c.get("id")
                                break
                        if transfer_id:
                            break
                    except Exception:
                        pass
                if not transfer_id:
                    yield _sse({"type": "error", "code": "slskd_no_transfer_id", "retryable": True,
                                "message": "slskd accepted the download but no transfer id could be located"})
                    return

            done = False
            queue_position_seen = None
            for attempt in range(200):
                await asyncio.sleep(3)
                try:
                    if await request.is_disconnected():
                        return
                except Exception:
                    pass
                try:
                    dr = await client.get(
                        f"{slskd_url}/api/v0/transfers/downloads/{username}/{transfer_id}",
                        headers=auth_headers,
                    )
                    if dr.status_code != 200:
                        continue
                    t = dr.json()
                    state = t.get("state", "")
                    pct = float(t.get("percentComplete", 0) or 0)
                    if "Queued, Remotely" in state:
                        place = t.get("placeInQueue")
                        if isinstance(place, int) and place > 0:
                            queue_position_seen = place
                            msg = f"Waiting in {username}'s queue · #{place}"
                        elif queue_position_seen:
                            msg = f"Waiting in {username}'s queue · #{queue_position_seen}"
                        else:
                            msg = f"Waiting in {username}'s queue…"
                        yield _sse({"type": "progress", "pct": 18, "message": msg})
                    elif "Queued, Locally" in state:
                        yield _sse({"type": "progress", "pct": 16, "message": f"Asking {username}…"})
                    elif state == "Initializing":
                        yield _sse({"type": "progress", "pct": 19, "message": f"Connecting to {username}…"})
                    else:
                        yield _sse({"type": "progress",
                                    "pct": min(int(20 + pct * 0.7), 90),
                                    "message": f"Downloading from {username} · {pct:.0f}%"})
                    state_norm = state.lower()
                    if "succeeded" in state_norm or "completed, succeeded" in state_norm:
                        done = True
                        break
                    if pct >= 99.9 and ("completed" in state_norm or state == ""):
                        done = True
                        break
                    if pct >= 100.0 and not any(
                        e in state_norm for e in
                        ("errored", "rejected", "cancelled", "timedout", "aborted", "failed")
                    ):
                        done = True
                        break
                    if any(x in state for x in ("Errored", "Rejected", "Cancelled", "TimedOut", "Aborted")):
                        reason = (t.get("exception") or
                                  t.get("errorMessage") or
                                  t.get("stateDescription") or "").strip()
                        if "Rejected" in state:
                            msg = f"{username} rejected the request (likely queue full or you're not a friend)."
                        elif "TimedOut" in state:
                            msg = f"Timed out connecting to {username}. They may be behind a firewall."
                        elif "Cancelled" in state or "Aborted" in state:
                            msg = f"{username} cancelled the transfer."
                        elif reason:
                            msg = f"{username}: {reason}"
                        else:
                            msg = (f"{username} couldn't send the file (peer-to-peer connection failed — "
                                   "check that slskd's listen port is reachable).")
                        yield _sse({"type": "error", "code": "slskd_transfer_failed", "retryable": True,
                                    "message": msg})
                        return
                    if state == "Initializing" and attempt >= 20:
                        yield _sse({"type": "error", "code": "slskd_stuck", "retryable": True,
                                    "message": f"{username} accepted but won't start the transfer."})
                        return
                except Exception:
                    pass

            if not done:
                yield _sse({"type": "error", "code": "slskd_timeout",
                            "message": "slskd download timed out"})
                return

    local = await _slskd_find_local_file(short_name)
    if not local:
        yield _sse({"type": "error", "code": "slskd_file_missing",
                    "message": "Download finished but file was not found on disk"})
        return

    # Move into the user's library so it's playable later, organized
    # by Artist/Album/Title.ext.
    try:
        track_title = (track.get("title") or "").strip() or os.path.splitext(short_name)[0]
        track_artist = (track.get("artist") or "").strip()
        track_album = (track.get("album") or "").strip()
        dest_root = (
            _audiobook_save_dir(cfg) if kind == "audiobook"
            else _permanent_music_dir(cfg)
        )
        ext_w_dot = os.path.splitext(local)[1].lower()
        organized_rel = _organized_relpath(kind, track_title, track_artist, track_album, ext_w_dot)
        dest_path = os.path.join(dest_root, organized_rel)
        os.makedirs(os.path.dirname(dest_path), exist_ok=True)
        if os.path.exists(dest_path) and os.path.getsize(dest_path) >= os.path.getsize(local):
            try:
                os.remove(local)
            except Exception:
                pass
        else:
            import shutil as _shutil
            _shutil.move(local, dest_path)
        local = dest_path
    except Exception as e:
        print(f"[slskd] move-to-library failed ({type(e).__name__}: {e})", flush=True)

    stream_path = "/slskd/file?path=" + urllib.parse.quote(local, safe="")
    yield _sse({
        "type": "ready",
        "stream_url": stream_path,
        "stream_url_relative": True,
        "filename": short_name,
        "filesize": filesize,
        "mime_type": mime,
        "info_hash": "",
        "torrent_id": "",
        "rd_link": "",
        "source_label": "Soulseek",
        "seeders": 0,
        "addon_local_file": local,
        "slskd_local_file": local,  # legacy alias for migrated entries
        "slskd_username": username,
        "slskd_transfer_id": transfer_id,
        "slskd_filename": filename,
        "slskd_short_name": short_name,
        "slskd_ext": ext,
    })
    yield _sse({"type": "done"})


@app.post("/resolve/stream")
@app.post("/{config}/resolve/stream")
async def resolve_stream(payload: dict, request: Request, config: str = ""):
    source = payload.get("source") or {}
    track = payload.get("track") or {}
    cfg = _config_from(request, payload)
    kind = (track.get("kind") or "").strip().lower()
    return StreamingResponse(
        _slskd_stream_events(source, track, cfg, request, kind),
        media_type="text/event-stream",
    )


# ──────────────────────────────────────────────────────────────────
# cache.resolve — re-resolve a saved peer track from local disk
# ──────────────────────────────────────────────────────────────────
@app.post("/cache/resolve")
@app.post("/{config}/cache/resolve")
async def cache_resolve(payload: dict, request: Request, config: str = ""):
    entry = payload.get("entry") or {}
    cfg = _config_from(request, payload)

    local = (entry.get("addon_local_file") or
             entry.get("slskd_local_file") or
             entry.get("local_file") or "").strip()
    if local:
        real = os.path.realpath(local)
        allowed_roots = [SLSKD_DOWNLOADS_DIR]
        try:
            allowed_roots.append(os.path.realpath(_permanent_music_dir(cfg)))
        except Exception:
            pass
        try:
            allowed_roots.append(os.path.realpath(_audiobook_save_dir(cfg)))
        except Exception:
            pass
        inside = any(real.startswith(root + os.sep) for root in allowed_roots)
        if inside and os.path.exists(real):
            short = entry.get("slskd_short_name") or entry.get("filename") or os.path.basename(real)
            last_dot = real.rfind(".")
            ext = real[last_dot + 1:].lower() if last_dot >= 0 else ""
            mime = SLSKD_AUDIO_MIME.get(ext, entry.get("mimeType") or "audio/mpeg")
            return {
                "streamUrl": "/slskd/file?path=" + urllib.parse.quote(real, safe=""),
                "streamUrlRelative": True,
                "filename": short,
                "mimeType": mime,
                "source": entry.get("source", "Soulseek"),
                "albumCover": entry.get("albumCover"),
                "seeders": 0,
            }
        # Path was set but file is gone → user-deletion case.
        return {
            "local_file_missing": True,
            "expected_path": local,
            "redispatch_payload": {
                "source": entry.get("source_payload") or {},
                "track": entry.get("track_payload") or {},
            },
        }
    # No local path recorded — auto-redispatch.
    return {
        "redispatch": True,
        "endpoint": "resolve.stream",
        "payload": {
            "source": entry.get("source_payload") or {},
            "track": entry.get("track_payload") or {},
        },
    }


# ──────────────────────────────────────────────────────────────────
# /slskd/file — serve completed peer download from disk
# ──────────────────────────────────────────────────────────────────
@app.get("/slskd/file")
@app.get("/{config}/slskd/file")
async def slskd_file(request: Request, path: str, config: str = ""):
    if not path:
        return Response(status_code=400)
    real = os.path.realpath(path)
    cfg = _config_from(request, {})
    allowed_roots = [os.path.realpath(SLSKD_DOWNLOADS_DIR)]
    try:
        allowed_roots.append(os.path.realpath(_permanent_music_dir(cfg)))
    except Exception:
        pass
    try:
        allowed_roots.append(os.path.realpath(_audiobook_save_dir(cfg)))
    except Exception:
        pass
    inside = False
    for root in allowed_roots:
        try:
            if os.path.commonpath([real, root]) == root:
                inside = True
                break
        except (ValueError, OSError):
            continue
    if not inside:
        return Response(status_code=403)
    if not os.path.exists(real):
        return Response(status_code=404)
    last_dot = real.rfind(".")
    ext = real[last_dot + 1:].lower() if last_dot >= 0 else ""
    mime = SLSKD_AUDIO_MIME.get(ext, "audio/mpeg")
    if ext not in SLSKD_BROWSER_NATIVE:
        import shutil
        ffmpeg_path = shutil.which("ffmpeg")
        if ffmpeg_path:
            async def transcode():
                proc = await asyncio.create_subprocess_exec(
                    ffmpeg_path, "-i", real, "-f", "mp3", "-ab", "320k", "-vn", "pipe:1",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                try:
                    while True:
                        chunk = await proc.stdout.read(65536)
                        if not chunk:
                            break
                        yield chunk
                finally:
                    try:
                        proc.kill()
                    except Exception:
                        pass
                    await proc.wait()
            return StreamingResponse(transcode(), media_type="audio/mpeg")
    return FileResponse(real, media_type=mime, filename=os.path.basename(real))


# ──────────────────────────────────────────────────────────────────
# /slskd/status — health probe used by the configure UI
# ──────────────────────────────────────────────────────────────────
@app.get("/slskd/status")
@app.get("/{config}/slskd/status")
async def slskd_status(request: Request, config: str = ""):
    cfg = _config_from(request, None)
    slskd_url = _slskd_url(cfg)
    try:
        auth_headers = await _slskd_auth_headers(cfg)
        async with httpx.AsyncClient(timeout=5) as client:
            r = await client.get(f"{slskd_url}/api/v0/application", headers=auth_headers)
            if r.status_code != 200:
                return {"enabled": True, "connected": False, "error": f"HTTP {r.status_code}"}
            d = r.json()
            server = d.get("server", {})
            return {
                "enabled": True,
                "connected": "Connected" in server.get("state", ""),
                "username": d.get("user", {}).get("username", ""),
                "version": d.get("version", {}).get("current", ""),
            }
    except Exception as e:
        return {"enabled": True, "connected": False, "error": str(e)}


# ──────────────────────────────────────────────────────────────────
# /configure — install URL builder
# ──────────────────────────────────────────────────────────────────
#
# Renders a simple HTML form from the manifest schema. The user fills
# in slskd creds + storage dirs, hits Generate, and gets back an
# install URL with the config base64url-encoded into the path. Same
# wire shape as the tunnel-aio install URL — just a smaller schema
# so the form is shorter.

_CONFIGURE_HTML = """<!doctype html>
<html><head><meta charset="utf-8"><title>__NAME__ — Configure</title>
<style>
  body { font: 14px/1.5 -apple-system,system-ui,sans-serif;
         max-width: 640px; margin: 40px auto; padding: 0 20px;
         color: #e6e6e6; background: #0e0f12; }
  h1 { font-size: 22px; margin: 0 0 4px; }
  .sub { color: #888; font-size: 13px; margin-bottom: 24px; }
  fieldset { border: 1px solid #2a2d33; border-radius: 8px;
             margin: 0 0 18px; padding: 16px 20px 20px; }
  legend { padding: 0 8px; color: #ccc; font-weight: 600; }
  .desc { font-size: 12px; color: #777; margin: -4px 0 14px; }
  .field { margin-top: 12px; }
  .field label { display: block; font-size: 13px; color: #aaa;
                 margin: 0 0 6px; }
  .field .help { font-size: 11px; color: #777; margin-top: 4px; }
  input[type=text], input[type=password] {
    width: 100%; box-sizing: border-box; padding: 9px 11px;
    background: #1a1c20; color: #e6e6e6;
    border: 1px solid #2a2d33; border-radius: 6px;
    font-size: 13px; font-family: inherit;
  }
  input:focus { outline: none; border-color: #4a90e2; }
  button {
    padding: 10px 20px;
    background: #4a90e2; color: #fff; border: 0;
    border-radius: 6px; font-size: 14px; font-weight: 600;
    cursor: pointer; font-family: inherit;
  }
  button:hover { background: #5aa0f2; }
  #out { margin-top: 18px; padding: 14px; background: #1a1c20;
         border: 1px solid #2a2d33; border-radius: 6px;
         font-family: monospace; font-size: 12px; word-break: break-all;
         color: #9cf; min-height: 40px; }
  #out.empty { color: #555; font-style: italic; }
  #copyBtn { margin-top: 8px; padding: 6px 14px; font-size: 12px;
             background: transparent; border: 1px solid #3a3d43;
             color: #aaa; }
  #copyBtn:hover { color: #fff; border-color: #4a90e2; }
</style></head><body>
<h1>__NAME__</h1>
<div class="sub">Build your install URL — settings are baked into the path, no per-user state on the addon.</div>

<form id="f">
  __FIELDS__
  <button type="submit">Save</button>
</form>

<div id="out" class="empty">Your install URL will appear here.</div>
<button id="copyBtn" style="display:none">Copy URL</button>
<div id="hint" style="margin-top:10px;font-size:12px;color:#777">Tip: when opened from inside Tunnel, Save sends settings back automatically. Otherwise paste the URL into Tunnel → Addons → Install.</div>

<script>
const SCHEMA = __SCHEMA__;
const PREFILL = __PREFILL__;
const ADDON_ID = "__ADDON_ID__";
const ADDON_BASE = window.location.origin;

function leafFields(schema) {
  const out = [];
  for (const f of schema || []) {
    if (f.type === 'section') {
      for (const sub of (f.fields || [])) out.push(sub);
    } else {
      out.push(f);
    }
  }
  return out;
}

// Hydrate prefilled values
const fields = leafFields(SCHEMA);
for (const f of fields) {
  const el = document.getElementById('inp_' + f.key);
  if (!el) continue;
  const v = PREFILL[f.key];
  if (v !== undefined && v !== null) el.value = v;
}

function b64urlEncode(jsonStr) {
  const b = btoa(jsonStr);
  return b.replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

document.getElementById('f').addEventListener('submit', (e) => {
  e.preventDefault();
  const cfg = {};
  for (const f of fields) {
    const el = document.getElementById('inp_' + f.key);
    if (!el) continue;
    const val = (el.value || '').trim();
    if (val) cfg[f.key] = val;
  }
  const seg = b64urlEncode(JSON.stringify(cfg));
  const url = ADDON_BASE + '/' + seg;
  const out = document.getElementById('out');
  out.textContent = url;
  out.classList.remove('empty');
  document.getElementById('copyBtn').style.display = 'inline-block';
  // Auto-apply when opened from inside Tunnel — AddonsView listens
  // for this exact shape and validates origin against the installed
  // addon by addonId before calling registry.install.
  try {
    if (window.opener && !window.opener.closed) {
      window.opener.postMessage({
        type: 'tunnel-addon:install',
        url: url,
        addonId: ADDON_ID,
      }, '*');
      const hint = document.getElementById('hint');
      if (hint) hint.textContent = 'Sent to Tunnel ✓ — you can close this tab.';
    }
  } catch {}
});

document.getElementById('copyBtn').addEventListener('click', async () => {
  try {
    await navigator.clipboard.writeText(document.getElementById('out').textContent);
    const btn = document.getElementById('copyBtn');
    btn.textContent = 'Copied ✓';
    setTimeout(() => { btn.textContent = 'Copy'; }, 1500);
  } catch {}
});
</script>
</body></html>"""


def _render_field(f: dict) -> str:
    key = f.get("key", "")
    label = f.get("label", key)
    desc = f.get("description", "")
    placeholder = f.get("placeholder", "")
    ftype = f.get("type", "text")
    input_type = "password" if ftype == "password" else "text"
    desc_html = f'<div class="help">{desc}</div>' if desc else ""
    return (
        f'<div class="field">'
        f'<label for="inp_{key}">{label}</label>'
        f'<input id="inp_{key}" type="{input_type}" placeholder="{placeholder}" autocomplete="off">'
        f'{desc_html}'
        f'</div>'
    )


def _render_section(section: dict) -> str:
    label = section.get("label", "")
    desc = section.get("description", "")
    desc_html = f'<div class="desc">{desc}</div>' if desc else ""
    inner = "\n  ".join(_render_field(f) for f in section.get("fields", []))
    return f'<fieldset><legend>{label}</legend>{desc_html}\n  {inner}\n</fieldset>'


@app.get("/configure", response_class=HTMLResponse)
@app.get("/{config}/configure", response_class=HTMLResponse)
async def configure(request: Request, config: str = ""):
    """Render the install-URL builder. If the user lands on
    /{config}/configure, decode the existing config and pre-fill
    so they can edit instead of retyping."""
    prefill: dict = {}
    raw = request.path_params.get("config", "") or ""
    if raw:
        try:
            pad = "=" * (-len(raw) % 4)
            decoded = base64.urlsafe_b64decode(raw + pad).decode("utf-8")
            obj = json.loads(decoded)
            if isinstance(obj, dict):
                prefill = obj
        except Exception:
            pass

    schema = MANIFEST.get("settings_schema", [])
    sections_html = "\n".join(_render_section(s) for s in schema)
    html = (_CONFIGURE_HTML
            .replace("__NAME__", MANIFEST.get("name", "Tunnel addon"))
            .replace("__FIELDS__", sections_html)
            .replace("__SCHEMA__", json.dumps(schema))
            .replace("__ADDON_ID__", MANIFEST.get("id", ""))
            .replace("__PREFILL__", json.dumps(prefill)))
    return html

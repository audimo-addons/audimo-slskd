# audimo-slskd
#
# Local-only addon. Designed to run on the user's own machine
# alongside their slskd daemon — NOT for hosted multi-tenant deploy.
# slskd's terms forbid running one daemon as a service for many
# users; the legal posture of "music app with built-in Soulseek"
# is also worse than "music app that supports plugins."
#
# This image gives users who'd rather not run a Python venv a
# `docker compose up` path that sits next to their slskd container.

FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# ffmpeg: the /slskd/file endpoint transcodes non-browser-native
# audio (FLAC / WAV / etc.) to MP3 on the fly so the desktop's
# WebView can play it. Without ffmpeg those files return as-is,
# which works in Tauri's WebKit but fails in plain browsers.
RUN apt-get update && apt-get install -y --no-install-recommends \
        ffmpeg \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt ./
RUN pip install -r requirements.txt

COPY server.py ./

# slskd's downloads volume — mount the same path slskd writes to.
# Music + audiobook output dirs are also volume-mounted so completed
# downloads land where the user expects.
ENV TUNNEL_SLSKD_DOWNLOADS=/slskd-downloads \
    TUNNEL_SLSKD_MUSIC_DIR=/downloads/music \
    TUNNEL_SLSKD_AUDIOBOOK_DIR=/downloads/audiobooks
VOLUME ["/slskd-downloads", "/downloads"]

EXPOSE 9006

# --no-access-log: the {config} segment in URLs encodes user secrets
# (slskd password). Default access logs would leak it to stdout.
ENV TUNNEL_ACCESS_LOG_OK=1

CMD ["uvicorn", "server:app", \
     "--host", "0.0.0.0", \
     "--port", "9006", \
     "--no-access-log", \
     "--proxy-headers"]

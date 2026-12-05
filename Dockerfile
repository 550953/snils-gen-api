# syntax=docker/dockerfile:1
FROM python:3.12.7-slim-bookworm

# Security: non-root user
RUN groupadd --gid 1000 app \
 && useradd --uid 1000 --gid 1000 --create-home --shell /bin/bash app

WORKDIR /app

# System deps (minimal)
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates \
      libpq5 \
 && rm -rf /var/lib/apt/lists/*

# Python deps: only from the hashed lock (scripts/lock.sh); a package whose hash
# is not listed is refused.
COPY requirements.txt .
RUN grep -q -- '--hash=sha256:' requirements.txt \
 || { echo "requirements.txt has no hashes: run scripts/lock.sh and commit the result" >&2; exit 1; }
RUN pip install --no-cache-dir pip==24.3.1 \
 && pip install --no-cache-dir --require-hashes -r requirements.txt

# Application code
COPY --chown=app:app app/ ./app/
COPY --chown=app:app sql/ ./sql/

# Runtime
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    FORWARDED_ALLOW_IPS=127.0.0.1
# FORWARDED_ALLOW_IPS: which peers may set X-Forwarded-For (uvicorn reads it).
# Default trusts only a proxy on localhost; behind a platform proxy (Render)
# set it explicitly in the service environment, see render.yaml.

USER app
# Render injects PORT (10000 by default); locally it falls back to 8000.
ENV PORT=8000
EXPOSE 8000

# Healthcheck (optional, Render uses its own)
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD python -c "import os, urllib.request; urllib.request.urlopen('http://127.0.0.1:%s/healthz' % os.environ.get('PORT', '8000'))" || exit 1

# `exec`: uvicorn becomes PID 1 and gets Render's SIGTERM itself, so the shutdown
# (final flush of progress to Postgres) really runs.
CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port ${PORT} --proxy-headers"]

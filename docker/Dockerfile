# HIT Attendance & Marks System — app image
# Pure-Python dependencies only (no system libraries needed beyond libpq for
# talking to Postgres), so this build is small and fast.
FROM python:3.11-slim

WORKDIR /app

# libpq5 is the runtime client library psycopg2-binary needs to actually
# connect to Postgres (the "binary" wheel bundles its own libpq internally on
# most platforms, but installing it system-side too avoids any edge-case
# version mismatch on slim images).
RUN apt-get update && apt-get install -y --no-install-recommends \
        libpq5 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY server.py .
COPY public/ ./public/

ENV PYTHONUNBUFFERED=1

EXPOSE 5000

# Basic health check so `docker ps` / `docker compose ps` shows real status,
# and so restart policies can detect a hung app, not just a crashed one.
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:5000/login', timeout=3)" || exit 1

CMD ["python", "server.py"]

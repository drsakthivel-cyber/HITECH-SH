# Running with Docker (optional — for later)

> **This is an optional alternative install path, not required.** If you
> followed the main `INSTALL.md` in the parent folder, your app already
> works — you don't need anything here. This folder is for when/if you
> upgrade the department PC to Windows 10 or 11 and want to simplify
> ongoing maintenance by switching to Docker. Until then, ignore this folder.

This replaces the local Postgres install + NSSM service with two containers —
the app and its database — both managed by Docker Compose. Docker restarts
both automatically on boot (if Docker Desktop is set to start with Windows),
so this fully replaces what NSSM was doing, with one `docker compose` command
instead of separately managing a Postgres install and a Windows service.

**Requires Windows 10 or 11** (Docker Desktop does not support Windows 8/8.1
at all — this is a hard requirement from Docker, not something any app
packaging can work around).

---

## 1. Install Docker Desktop

1. Download from https://www.docker.com/products/docker-desktop/
2. Run the installer — accept the default option to use the **WSL 2 backend**
   when prompted (this is the modern, recommended option; Hyper-V is the
   older alternative and not needed here)
3. Restart when it asks you to
4. Open Docker Desktop once, let it finish its first-time setup
5. In Docker Desktop → Settings → General, confirm **"Start Docker Desktop
   when you sign in to your computer"** is checked — this is what makes your
   containers come back automatically after a reboot, same job NSSM was doing

---

## 2. Set up the project folder

This `docker/` folder should stay exactly where it is — **inside** your
`hit3/` project folder, as a subfolder alongside `server.py`, `public/`,
etc. The build is set up to reach up one level to find those files, so
don't move `docker/` out on its own.

```
hit3/
├── server.py
├── requirements.txt
├── public/
│   ├── login.html
│   ├── index.html
│   └── ...
└── docker/                        ← you are here
    ├── Dockerfile
    ├── docker-compose.yml
    ├── .dockerignore
    ├── .env                       ← you create this — see below
    └── migrate_postgres_to_docker.py
```

Copy `.env.example` to `.env` (inside `docker/`) and set a real password:
```
POSTGRES_PASSWORD=pick_a_real_password_here
```
(`.env` holds the only secret this setup needs — keep it out of any backups
you share publicly, same as you would with any password.)

All the `docker compose` commands below are run **from inside this `docker/`
folder** — `cd` into it first.

---

## 3. If you have existing data — migrate it first

If your current NSSM-run app already has real students/attendance/marks in
its local Postgres database, bring that data along rather than starting over.

1. Start just the new (currently empty) Docker database:
   ```
   docker compose up -d db
   ```
2. In `docker-compose.yml`, temporarily uncomment the two `ports:` lines
   under the `db` service (so your Windows host can reach it), then:
   ```
   docker compose up -d
   ```
3. Run the migration script (from your Windows host, not inside a container):
   ```
   pip install psycopg2-binary
   python migrate_postgres_to_docker.py ^
       --source "postgresql://postgres:YOUR_OLD_PASSWORD@localhost:5432/hit_attendance" ^
       --target "postgresql://hit_admin:YOUR_NEW_PASSWORD@localhost:5432/hit_attendance"
   ```
   (`YOUR_OLD_PASSWORD` is whatever you set up when you installed Postgres
   directly on Windows earlier; `YOUR_NEW_PASSWORD` is what you just put in `.env`.)
4. You'll see a count of records and files copied. Your original local
   Postgres is untouched — this only reads from it.
5. Re-comment those two `ports:` lines in `docker-compose.yml` (not needed
   for normal use — only exposing Postgres to the host machine was needed for
   the migration step itself) and run `docker compose up -d` once more.

If you're starting fresh with no existing data, skip this section entirely.

---

## 4. Build and start

```
docker compose up -d --build
```

First run takes a few minutes (downloading the Python and Postgres base
images, installing dependencies). After that, starts in seconds.

Open **http://localhost:5000** — should look and work exactly as before.

---

## Updating modules / making code changes

For day-to-day running, use the normal command:
```
docker compose up -d --build
```

For **active development** — when you're updating modules yourself or
working with an AI coding tool — use dev mode instead:
```
docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d --build
```

This mounts your real `server.py` and `public/` folder directly into the
running container. Edit a file, save it, and the change takes effect
immediately (Flask auto-reloads on `.py` changes; HTML/JS changes are
instant since browsers always fetch the latest file). No rebuild loop.

It also turns on full error tracebacks in the browser — so if you ever see
the generic **"Internal Server Error"** page, switch to dev mode and
reproduce the same action; you'll get the exact Python traceback right in
the browser instead of a blank error page, which tells you precisely what
broke and where.

Switch back to `docker compose up -d --build` (no `-f` flags) when you're
done — dev mode's full tracebacks shouldn't be left running on anything
other than your own machine while you're actively working.

### Working with an AI coding tool (e.g. Claude Code)

This Docker setup is a good fit for handing changes off to an AI coding
assistant:

1. Point the tool at your `hit3/` project folder (the one containing
   `server.py`, `public/`, and this `docker/` subfolder)
2. Start dev mode once: `docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d --build`
3. Ask the AI tool to make whatever change you need in `server.py` or the
   files under `public/`
4. Refresh your browser at `http://localhost:5000` — the change is already
   live, since the container is reading the same files the AI tool just edited
5. If something breaks, the browser will show the full traceback (dev mode
   is on) — paste that back to the AI tool to get it fixed

Claude Code specifically can run directly in this folder from a terminal,
edit `server.py`/`public/*.html` in place, and even run `docker compose`
commands itself if you ask it to — it doesn't need anything special set up
beyond what's already in this folder.

---

## Everyday commands

```
docker compose ps                 # see if both containers are running/healthy
docker compose logs -f web        # watch the app's logs live
docker compose logs -f db         # watch Postgres's logs live
docker compose down               # stop everything (data is NOT deleted)
docker compose up -d              # start it back up
docker compose up -d --build      # rebuild after you change server.py or public/
```

**Never run `docker compose down -v`** unless you genuinely want to delete
all your data — the `-v` flag also removes the database's storage volume.

---

## What happens to the old NSSM setup?

You don't need to uninstall anything right away. Once you've confirmed the
Docker version is working well (give it a few days of real use), you can:
```
nssm stop HIT
nssm remove HIT confirm
```
and optionally uninstall the standalone Postgres you'd installed directly on
Windows (Control Panel → Programs) — the Docker container has its own,
completely separate Postgres now, so the old one is no longer needed. Keep it
around a little longer than you think you need to, as a safety net, before
removing it.

---

## Why this is simpler going forward

- No more manually installing Postgres on Windows, remembering connection
  strings, or configuring NSSM's environment variables — `docker compose up -d`
  starts both the app and its database together, correctly wired to each other
- Updating the app is `docker compose up -d --build` after replacing
  `server.py`/`public/` files, instead of stopping a service, replacing
  files, and restarting it
- The database's data lives in a Docker-managed volume, isolated from
  whatever else is happening on the Windows machine

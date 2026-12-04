"""
Hindusthan Institute of Technology
Attendance & Marks Management System — Final v5
Cloud-ready: Render + GitHub data persistence + Google Drive backup

Run locally : python3 server.py
Run on Render: gunicorn server:app --bind 0.0.0.0:$PORT --workers 1 --threads 4
"""

import json, os, re, io, datetime, hashlib, uuid, zipfile, logging
from pathlib import Path
from functools import wraps
from contextlib import contextmanager
from flask import Flask, request, jsonify, send_from_directory, send_file, session, redirect, Response
from werkzeug.middleware.proxy_fix import ProxyFix

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ══════════════════════════════════════════════════════════════════════════════
# DATABASE LAYER — all application data lives in PostgreSQL.
# Two tables cover everything the app stores:
#   kv_store   (key TEXT PRIMARY KEY, value JSONB)   — every JSON "file" the app
#              used to keep on disk (students, config, users, attendance, marks,
#              endsem results, etc.) is a single row keyed by its old relative
#              file path, e.g. "students.json", "attendance/CSE-A_2026-01-01_FN.json"
#   blob_store (key TEXT PRIMARY KEY, content BYTEA) — binary files (report logos)
# This keeps every existing load_json()/save_json() call site in the app working
# completely unchanged — only the handful of places that touched the filesystem
# directly (globbing directories, logo uploads, backups) needed updating.
# ══════════════════════════════════════════════════════════════════════════════
import psycopg2
import psycopg2.pool
from psycopg2.extras import Json as PgJson

DATABASE_URL = os.environ.get("DATABASE_URL", "")

_pg_pool = None
def _pool():
    global _pg_pool
    if _pg_pool is None:
        if not DATABASE_URL:
            raise RuntimeError(
                "DATABASE_URL is not set. This app stores all data in PostgreSQL — "
                "set the DATABASE_URL environment variable to your Postgres connection string."
            )
        dsn = DATABASE_URL.replace("postgres://", "postgresql://", 1)
        _pg_pool = psycopg2.pool.ThreadedConnectionPool(1, 10, dsn)
    return _pg_pool

@contextmanager
def db_cursor(commit=False):
    conn = _pool().getconn()
    try:
        cur = conn.cursor()
        try:
            yield cur
            if commit:
                conn.commit()
        finally:
            cur.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        _pool().putconn(conn)

def init_db():
    """Create tables if they don't exist yet. Safe to call on every startup."""
    with db_cursor(commit=True) as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS kv_store (
                key        TEXT PRIMARY KEY,
                value      JSONB NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS blob_store (
                key          TEXT PRIMARY KEY,
                content      BYTEA NOT NULL,
                content_type TEXT NOT NULL,
                updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)
    log.info("Database ready (kv_store, blob_store tables OK).")

def db_get(key, default=None):
    with db_cursor() as cur:
        cur.execute("SELECT value FROM kv_store WHERE key = %s", (key,))
        row = cur.fetchone()
        return row[0] if row else default

def db_set(key, value):
    with db_cursor(commit=True) as cur:
        cur.execute("""
            INSERT INTO kv_store (key, value, updated_at) VALUES (%s, %s, now())
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()
        """, (key, PgJson(value)))

def db_delete(key):
    with db_cursor(commit=True) as cur:
        cur.execute("DELETE FROM kv_store WHERE key = %s", (key,))
        return cur.rowcount > 0

def db_exists(key):
    with db_cursor() as cur:
        cur.execute("SELECT 1 FROM kv_store WHERE key = %s", (key,))
        return cur.fetchone() is not None

def db_list_keys(prefix):
    """All kv_store keys starting with prefix, e.g. 'attendance/' or 'endsem/'."""
    with db_cursor() as cur:
        cur.execute("SELECT key FROM kv_store WHERE key LIKE %s ORDER BY key", (prefix.replace("%", r"\%") + "%",))
        return [r[0] for r in cur.fetchall()]

def db_all():
    with db_cursor() as cur:
        cur.execute("SELECT key, value FROM kv_store ORDER BY key")
        return {r[0]: r[1] for r in cur.fetchall()}

def blob_set(key, content, content_type):
    with db_cursor(commit=True) as cur:
        cur.execute("""
            INSERT INTO blob_store (key, content, content_type, updated_at) VALUES (%s, %s, %s, now())
            ON CONFLICT (key) DO UPDATE SET content = EXCLUDED.content,
                content_type = EXCLUDED.content_type, updated_at = now()
        """, (key, psycopg2.Binary(content), content_type))

def blob_get(key):
    with db_cursor() as cur:
        cur.execute("SELECT content, content_type FROM blob_store WHERE key = %s", (key,))
        row = cur.fetchone()
        return (bytes(row[0]), row[1]) if row else None

def blob_delete_prefix(prefix):
    with db_cursor(commit=True) as cur:
        cur.execute("DELETE FROM blob_store WHERE key LIKE %s", (prefix.replace("%", r"\%") + "%",))

def blob_list(prefix=""):
    with db_cursor() as cur:
        cur.execute("SELECT key FROM blob_store WHERE key LIKE %s ORDER BY key", (prefix.replace("%", r"\%") + "%",))
        return [r[0] for r in cur.fetchall()]

# ── Paths ─────────────────────────────────────────────────────────────────────
# NOTE: these Path objects are now only used to build *keys* into kv_store (via
# load_json/save_json below) — nothing is actually written to disk under DATA/
# anymore. PUBLIC still points at real files (login.html, index.html, etc.)
# since those are static app source files deployed with the code, not data.
BASE      = Path(__file__).parent
DATA      = BASE / "data"
PUBLIC    = BASE / "public"
ATT_DIR   = DATA / "attendance"
MARKS_DIR = DATA / "marks"
LOGO_DIR  = DATA / "logos"
ENDSEM_DIR = DATA / "endsem"

PUBLIC.mkdir(parents=True, exist_ok=True)

STUDENTS_FILE = DATA / "students.json"
CONFIG_FILE   = DATA / "config.json"
USERS_FILE    = DATA / "users.json"
SUBJECT_GROUPS_FILE = DATA / "subject_groups.json"

# ── Sections ──────────────────────────────────────────────────────────────────
DEFAULT_SECTIONS = [
    "CSE-A","CSE-B","CSE-C",
    "AI&DS-A","AI&DS-B","AI&DS-C",
    "ECE-A","ECE-B",
    "IT-A","IT-B",
    "AERO","MECH"
]
UNASSIGNED_SECTION = "Unassigned"

def get_sections():
    """Return the current list of sections, stored in config.json (editable by admin)."""
    cfg = load_json(CONFIG_FILE, {})
    secs = cfg.get("sections")
    if not secs:
        secs = list(DEFAULT_SECTIONS)
    return secs

def save_sections(secs):
    cfg = load_json(CONFIG_FILE, {})
    cfg["sections"] = secs
    save_json(CONFIG_FILE, cfg)

# ── Subject groups ────────────────────────────────────────────────────────────
# A "subject group" lets an admin define a subject list (name + code) ONCE and
# apply it to several sections at a time (e.g. CSE-A, CSE-B, CSE-C all share the
# same subjects). A section can belong to at most one group.
def get_subject_groups():
    return load_json(SUBJECT_GROUPS_FILE, [])

def save_subject_groups(groups):
    save_json(SUBJECT_GROUPS_FILE, groups)

def get_subjects_for_section(section):
    """Return the list of [{code,name}] subjects configured for a section."""
    for g in get_subject_groups():
        if section in g.get("sections", []):
            return g.get("subjects", [])
    return []

# ── JSON helpers ──────────────────────────────────────────────────────────────
def _key(path):
    """Turn a DATA-relative Path into the kv_store key it was always implicitly
    using as a filename — e.g. DATA/'students.json' -> 'students.json',
    ATT_DIR/'CSE-A_2026-01-01_FN.json' -> 'attendance/CSE-A_2026-01-01_FN.json'."""
    p = Path(path)
    try:
        return p.relative_to(DATA).as_posix()
    except ValueError:
        return p.as_posix()

def load_json(path, default=None):
    val = db_get(_key(path))
    if val is not None:
        return val
    return default if default is not None else {}

def save_json(path, data):
    db_set(_key(path), data)

def safe(s):
    return re.sub(r"[^\w\-]", "_", str(s))

def att_file(section, date, sess):
    return ATT_DIR / f"{safe(section)}_{date}_{sess}.json"

def endsem_file(section, exam):
    """One uploaded end-semester result set = one section + one exam label
    (e.g. section 'ECE-A', exam 'Sem II - Apr 2026')."""
    return ENDSEM_DIR / f"{safe(section)}_{safe(exam)}.json"

def marks_file(section, exam, subject=""):
    """Marks are stored per section+exam, or per section+exam+subject once a
    subject group is set up for that section. Leaving subject blank keeps the
    original filename so pre-existing marks data keeps working untouched."""
    if subject:
        return MARKS_DIR / f"{safe(section)}_{safe(exam)}_{safe(subject)}.json"
    return MARKS_DIR / f"{safe(section)}_{safe(exam)}.json"

def today():
    return datetime.date.today().isoformat()

# ── Auth helpers ──────────────────────────────────────────────────────────────
def hash_pw(pw):
    return hashlib.sha256(pw.encode()).hexdigest()

DEFAULT_CONFIG = {
    "exams": ["CA1","CA2","CA3","Model"],
    "academic_year": "2025-2026",
    "semester": "ODD",
    "pass_mark": 50,                # CA total (out of 100) needed to be marked "Pass"
    "remove_locked": False,        # global lock for Remove Student button
    "fn_hours": 4,                 # hours in forenoon session (configurable)
    "an_hours": 3,                 # hours in afternoon session (configurable)
    "college_name": "Hindusthan Institute of Technology",
    "department_name": "Department of Science and Humanities",
    "logo_left_url":  "",          # left-side report logo (URL or uploaded file path)
    "logo_right_url": "",          # right-side report logo (URL or uploaded file path)
    "subject_credits": {},         # optional {subject_code: credit_value} for weighted GPA;
                                    # any subject code not listed here defaults to 1 credit
}

def get_config():
    cfg = load_json(CONFIG_FILE, {})
    for k, v in DEFAULT_CONFIG.items():
        if k not in cfg:
            cfg[k] = v
    return cfg

def save_config(cfg):
    save_json(CONFIG_FILE, cfg)

def get_users():
    users = load_json(USERS_FILE, None)
    if not users:
        users = {
            "admin":  {"password": hash_pw("admin123"), "role": "admin",  "name": "Administrator"},
            "staff1": {"password": hash_pw("staff123"),  "role": "staff",  "name": "Staff User 1"},
        }
        save_json(USERS_FILE, users)
    return users

def save_users(u):
    save_json(USERS_FILE, u)

def login_required(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if not session.get("user"):
            return jsonify({"error": "Not logged in"}), 401
        return f(*args, **kwargs)
    return wrapper

def admin_required(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if not session.get("user"):
            return jsonify({"error": "Not logged in"}), 401
        if session.get("role") != "admin":
            return jsonify({"error": "Admin only"}), 403
        return f(*args, **kwargs)
    return wrapper

# ── Flask app ─────────────────────────────────────────────────────────────────
app = Flask(__name__, static_folder=str(PUBLIC))
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)
init_db()  # create tables synchronously before any request can be served
app.secret_key = os.environ.get("FLASK_SECRET", "HIT_LOCAL_DEV_SECRET_2024")
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["PERMANENT_SESSION_LIFETIME"] = datetime.timedelta(hours=12)

# ══════════════════════════════════════════════════════════════════════════════
# LOCAL BACKUP — manual "Download ZIP" only.
# Earlier versions of this app pushed data to GitHub/Google Drive on every save,
# to work around Render's free-tier disk being wiped on restart. Running locally
# with a real Postgres database, that problem doesn't exist — Postgres persists
# on its own — so all that cloud-sync complexity has been removed. What's left
# is a simple "export everything to a ZIP" you can trigger manually (Admin Panel)
# any time you want an offline copy, e.g. before a Windows update or on a USB
# drive for extra peace of mind.
#
# background_backup() is kept as a callable no-op (rather than removing it and
# every call site) since dozens of save/upload endpoints throughout this file
# call it after a write — it's simply inert now that there's nothing to push
# anywhere. Postgres already has the data as soon as save_json()/db_set() return.
# ══════════════════════════════════════════════════════════════════════════════
def background_backup(label="auto"):
    pass

def build_backup_zip():
    """Build a ZIP of everything in Postgres, in memory — used by the manual
    'Download Backup ZIP' button in the Admin Panel."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for key, value in db_all().items():
            zf.writestr(f"data/{key}", json.dumps(value, ensure_ascii=False, indent=2))
        for key in blob_list(""):
            content, _ctype = blob_get(key)
            zf.writestr(f"data/{key}", content)
    buf.seek(0)
    return buf.read()

# ══════════════════════════════════════════════════════════════════════════════
# STATIC ROUTES
# ══════════════════════════════════════════════════════════════════════════════
@app.route("/healthz")
def healthz():
    return jsonify({"ok": True}), 200

@app.route("/")
def root():
    if not session.get("user"):
        return send_from_directory(PUBLIC, "login.html")
    return send_from_directory(PUBLIC, "index.html")

@app.route("/login")
def login_page():
    return send_from_directory(PUBLIC, "login.html")

@app.route("/app")
def app_page():
    if not session.get("user"):
        return redirect("/login")
    return send_from_directory(PUBLIC, "index.html")

@app.route("/<path:filename>")
def serve_static(filename):
    return send_from_directory(PUBLIC, filename)

# ══════════════════════════════════════════════════════════════════════════════
# AUTH
# ══════════════════════════════════════════════════════════════════════════════
@app.route("/api/auth/default-check")
def default_check():
    """Public, no-login endpoint: tells the login page whether default
    factory passwords are still active, so it can show the hint only then."""
    users = get_users()
    admin_default = users.get("admin", {}).get("password") == hash_pw("admin123")
    staff_default = users.get("staff1", {}).get("password") == hash_pw("staff123")
    return jsonify({"admin_default": admin_default, "staff_default": staff_default})

@app.route("/api/auth/login", methods=["POST"])
def do_login():
    body     = request.get_json(force=True) or {}
    username = body.get("username", "").strip().lower()
    password = body.get("password", "")
    users    = get_users()
    u        = users.get(username)
    if not u or u["password"] != hash_pw(password):
        return jsonify({"error": "Invalid username or password"}), 401
    session.permanent = True
    session["user"]   = username
    session["role"]   = u["role"]
    session["name"]   = u["name"]
    return jsonify({"ok": True, "role": u["role"], "name": u["name"], "username": username})

@app.route("/api/auth/logout", methods=["POST"])
def do_logout():
    session.clear()
    return jsonify({"ok": True})

@app.route("/api/auth/me")
def auth_me():
    if not session.get("user"):
        return jsonify({"loggedIn": False})
    return jsonify({"loggedIn": True, "user": session["user"],
                    "role": session["role"], "name": session["name"]})

# ══════════════════════════════════════════════════════════════════════════════
# CONFIG
# ══════════════════════════════════════════════════════════════════════════════
@app.route("/api/config")
@login_required
def api_get_config():
    return jsonify(get_config())

# ── Sections management ──────────────────────────────────────────────────────
@app.route("/api/sections")
@login_required
def api_get_sections():
    return jsonify(get_sections())

@app.route("/api/sections", methods=["POST"])
@admin_required
def api_add_section():
    body = request.get_json(force=True) or {}
    name = str(body.get("name", "")).strip()
    if not name:
        return jsonify({"error": "Section name required"}), 400
    secs = get_sections()
    if any(s.lower() == name.lower() for s in secs):
        return jsonify({"error": "Section already exists"}), 400
    secs.append(name)
    save_sections(secs)
    background_backup("section-added")
    return jsonify({"ok": True, "sections": secs})

@app.route("/api/sections/rename", methods=["POST"])
@admin_required
def api_rename_section():
    body = request.get_json(force=True) or {}
    old_name = str(body.get("old_name", "")).strip()
    new_name = str(body.get("new_name", "")).strip()
    if not old_name or not new_name:
        return jsonify({"error": "Both old and new names required"}), 400
    secs = get_sections()
    if old_name not in secs:
        return jsonify({"error": "Section not found"}), 404
    if new_name != old_name and any(s.lower() == new_name.lower() for s in secs):
        return jsonify({"error": "A section with the new name already exists"}), 400
    secs[secs.index(old_name)] = new_name
    save_sections(secs)
    # update all students who belong to the renamed section
    students = load_json(STUDENTS_FILE, [])
    changed = 0
    for s in students:
        if s["section"] == old_name:
            s["section"] = new_name
            changed += 1
    if changed:
        save_json(STUDENTS_FILE, students)
    background_backup("section-renamed")
    return jsonify({"ok": True, "sections": secs, "students_updated": changed})

@app.route("/api/sections/<path:name>", methods=["DELETE"])
@admin_required
def api_delete_section(name):
    secs = get_sections()
    if name not in secs:
        return jsonify({"error": "Section not found"}), 404
    if name == UNASSIGNED_SECTION:
        return jsonify({"error": "Cannot delete the Unassigned section"}), 400

    # move any students in this section to Unassigned
    students = load_json(STUDENTS_FILE, [])
    moved = 0
    for s in students:
        if s["section"] == name:
            s["section"] = UNASSIGNED_SECTION
            moved += 1
    if moved:
        if UNASSIGNED_SECTION not in secs:
            secs.append(UNASSIGNED_SECTION)
        save_json(STUDENTS_FILE, students)

    secs = [s for s in secs if s != name]
    save_sections(secs)
    background_backup("section-deleted")
    return jsonify({"ok": True, "sections": secs, "students_moved": moved})

# ── Subject groups (shared subject lists across sections of the same class) ──
@app.route("/api/subject-groups")
@login_required
def api_get_subject_groups():
    return jsonify(get_subject_groups())

@app.route("/api/subjects-for-section")
@login_required
def api_subjects_for_section():
    return jsonify(get_subjects_for_section(request.args.get("section", "")))

@app.route("/api/subject-groups", methods=["POST"])
@admin_required
def api_save_subject_group():
    """Create a new group, or rename/re-scope an existing one (pass its id)."""
    body = request.get_json(force=True) or {}
    name = str(body.get("name", "")).strip()
    sections = [s for s in (body.get("sections") or []) if s in get_sections()]
    if not name:
        return jsonify({"error": "Group name required"}), 400
    groups = get_subject_groups()
    gid = str(body.get("id", "")).strip()
    existing = next((g for g in groups if g["id"] == gid), None) if gid else None
    # a section can only belong to one group at a time — strip it out of any others
    for g in groups:
        if existing is None or g["id"] != existing["id"]:
            g["sections"] = [s for s in g["sections"] if s not in sections]
    if existing:
        existing["name"] = name
        existing["sections"] = sections
    else:
        groups.append({"id": str(uuid.uuid4())[:12], "name": name, "sections": sections, "subjects": []})
    save_subject_groups(groups)
    background_backup("subject-group-saved")
    return jsonify({"ok": True, "groups": groups})

@app.route("/api/subject-groups/<gid>", methods=["DELETE"])
@admin_required
def api_delete_subject_group(gid):
    groups = [g for g in get_subject_groups() if g["id"] != gid]
    save_subject_groups(groups)
    background_backup("subject-group-deleted")
    return jsonify({"ok": True, "groups": groups})

@app.route("/api/subject-groups/<gid>/subjects", methods=["POST"])
@admin_required
def api_add_subjects_bulk(gid):
    """Bulk-add subjects to a group. Body: {text:"Name, Code\\nName2, Code2"}
    or {subjects:[{name,code}, ...]}. Duplicate codes (case-insensitive) are skipped."""
    body = request.get_json(force=True) or {}
    groups = get_subject_groups()
    g = next((g for g in groups if g["id"] == gid), None)
    if not g:
        return jsonify({"error": "Subject group not found"}), 404

    incoming = list(body.get("subjects") or [])
    for line in (body.get("text") or "").splitlines():
        line = line.strip()
        if not line:
            continue
        parts = [p.strip() for p in re.split(r",|\t", line)]
        if len(parts) >= 2 and parts[0] and parts[1]:
            incoming.append({"name": parts[0], "code": parts[1]})

    existing_codes = {s["code"].strip().lower() for s in g["subjects"]}
    added, skipped = 0, 0
    for s in incoming:
        name = str(s.get("name", "")).strip()
        code = str(s.get("code", "")).strip()
        if not name or not code or code.lower() in existing_codes:
            skipped += 1
            continue
        g["subjects"].append({"name": name, "code": code})
        existing_codes.add(code.lower())
        added += 1
    save_subject_groups(groups)
    background_backup("subjects-bulk-added")
    return jsonify({"ok": True, "added": added, "skipped": skipped, "subjects": g["subjects"]})

@app.route("/api/subject-groups/<gid>/subjects/<code>", methods=["DELETE"])
@admin_required
def api_delete_subject(gid, code):
    groups = get_subject_groups()
    g = next((g for g in groups if g["id"] == gid), None)
    if not g:
        return jsonify({"error": "Subject group not found"}), 404
    g["subjects"] = [s for s in g["subjects"] if s["code"].lower() != code.lower()]
    save_subject_groups(groups)
    background_backup("subject-deleted")
    return jsonify({"ok": True, "subjects": g["subjects"]})

# ── Report logos (left / right) ────────────────────────────────────────────────
ALLOWED_LOGO_EXT = {"png", "jpg", "jpeg", "gif", "webp"}
LOGO_MIME = {"png": "image/png", "jpg": "image/jpeg", "jpeg": "image/jpeg",
             "gif": "image/gif", "webp": "image/webp"}

@app.route("/api/logo/upload", methods=["POST"])
@admin_required
def upload_logo():
    side = request.form.get("side", "")  # "left" or "right"
    if side not in ("left", "right"):
        return jsonify({"error": "side must be 'left' or 'right'"}), 400
    if "file" not in request.files:
        return jsonify({"error": "No file uploaded"}), 400
    f = request.files["file"]
    ext = f.filename.rsplit(".", 1)[-1].lower() if "." in f.filename else ""
    if ext not in ALLOWED_LOGO_EXT:
        return jsonify({"error": f"Unsupported file type: {ext}"}), 400
    fname = f"logo_{side}.{ext}"
    # remove any previous logo for this side (different extension)
    blob_delete_prefix(f"logos/logo_{side}.")
    blob_set(f"logos/{fname}", f.read(), LOGO_MIME.get(ext, "application/octet-stream"))
    url = f"/api/logo/file/{fname}"
    cfg = get_config()
    cfg[f"logo_{side}_url"] = url
    save_config(cfg)
    background_backup(f"logo-{side}-uploaded")
    return jsonify({"ok": True, "url": url})

@app.route("/api/logo/file/<fname>")
def serve_logo(fname):
    safe_fname = Path(fname).name  # prevent path traversal
    result = blob_get(f"logos/{safe_fname}")
    if not result:
        return jsonify({"error": "Not found"}), 404
    content, content_type = result
    return Response(content, mimetype=content_type)

@app.route("/api/logo/<side>", methods=["DELETE"])
@admin_required
def delete_logo(side):
    if side not in ("left", "right"):
        return jsonify({"error": "side must be 'left' or 'right'"}), 400
    blob_delete_prefix(f"logos/logo_{side}.")
    cfg = get_config()
    cfg[f"logo_{side}_url"] = ""
    save_config(cfg)
    background_backup(f"logo-{side}-removed")
    return jsonify({"ok": True})

@app.route("/api/config/exams", methods=["POST"])
@login_required
def add_exam():
    body = request.get_json(force=True) or {}
    name = body.get("name", "").strip()
    cfg  = get_config()
    if name and name not in cfg["exams"]:
        cfg["exams"].append(name)
        save_config(cfg)
    return jsonify(cfg)

@app.route("/api/config/settings", methods=["POST"])
@login_required
def save_settings():
    body = request.get_json(force=True) or {}
    cfg  = get_config()
    for key in ["academic_year", "semester",
                "college_name", "department_name",
                "logo_left_url", "logo_right_url"]:
        if key in body:
            cfg[key] = str(body[key]).strip()
    for key in ["fn_hours", "an_hours"]:
        if key in body:
            try:
                v = float(body[key])
                if v > 0:
                    cfg[key] = v
            except (TypeError, ValueError):
                pass
    if "pass_mark" in body:
        try:
            v = float(body["pass_mark"])
            if 0 <= v <= 100:
                cfg["pass_mark"] = v
        except (TypeError, ValueError):
            pass
    save_config(cfg)
    background_backup("settings")
    return jsonify(cfg)

# ── Admin: toggle Remove lock ──────────────────────────────────────────────────
@app.route("/api/admin/remove-lock", methods=["POST"])
@admin_required
def toggle_remove_lock():
    body   = request.get_json(force=True) or {}
    locked = bool(body.get("locked", False))
    cfg    = get_config()
    cfg["remove_locked"] = locked
    save_config(cfg)
    return jsonify({"ok": True, "remove_locked": locked})

# ── Admin: users ───────────────────────────────────────────────────────────────
@app.route("/api/admin/users", methods=["GET"])
@admin_required
def list_users():
    users = get_users()
    return jsonify([{"username": k, "name": v["name"], "role": v["role"]}
                    for k, v in users.items()])

@app.route("/api/admin/users", methods=["POST"])
@admin_required
def create_user():
    body     = request.get_json(force=True) or {}
    username = body.get("username", "").strip().lower()
    password = body.get("password", "").strip()
    name     = body.get("name", "").strip()
    role     = body.get("role", "staff")
    if not username or not password or not name:
        return jsonify({"error": "All fields required"}), 400
    users = get_users()
    if username in users:
        return jsonify({"error": "Username already exists"}), 400
    users[username] = {"password": hash_pw(password), "role": role, "name": name}
    save_users(users)
    return jsonify({"ok": True})

@app.route("/api/admin/users/<uname>", methods=["DELETE"])
@admin_required
def delete_user(uname):
    if uname == "admin":
        return jsonify({"error": "Cannot delete admin"}), 400
    users = get_users()
    users.pop(uname, None)
    save_users(users)
    return jsonify({"ok": True})

@app.route("/api/admin/users/<uname>/password", methods=["POST"])
@admin_required
def change_password(uname):
    body = request.get_json(force=True) or {}
    pw   = body.get("password", "").strip()
    if not pw:
        return jsonify({"error": "Password required"}), 400
    users = get_users()
    if uname not in users:
        return jsonify({"error": "User not found"}), 404
    users[uname]["password"] = hash_pw(pw)
    save_users(users)
    return jsonify({"ok": True})

# ══════════════════════════════════════════════════════════════════════════════
# BACKUP — manual local ZIP download only (see comment above build_backup_zip
# for why the old GitHub/Drive sync was removed).
# ══════════════════════════════════════════════════════════════════════════════
@app.route("/api/backup/download")
@admin_required
def backup_download():
    """Download all data (everything in Postgres) as a ZIP right now."""
    zip_bytes = build_backup_zip()
    ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    return send_file(
        io.BytesIO(zip_bytes),
        mimetype="application/zip",
        as_attachment=True,
        download_name=f"HIT_Backup_{ts}.zip"
    )

@app.route("/api/backup/status")
@admin_required
def backup_status():
    """Simple sanity-check view of what's currently in the database."""
    return jsonify({
        "students": db_exists("students.json"),
        "attendance_files": len(db_list_keys("attendance/")),
        "marks_files": len(db_list_keys("marks/")),
        "endsem_files": len(db_list_keys("endsem/")),
        "student_profiles": len(load_json(PROFILES_FILE, {})) if db_exists("student_profiles.json") else 0,
    })

# ══════════════════════════════════════════════════════════════════════════════
# STUDENTS
# ══════════════════════════════════════════════════════════════════════════════
@app.route("/api/students", methods=["GET"])
@login_required
def get_students():
    return jsonify(load_json(STUDENTS_FILE, []))

@app.route("/api/students", methods=["POST"])
@login_required
def add_students():
    body     = request.get_json(force=True) or {}
    new_list = body.get("students", [])
    existing = load_json(STUDENTS_FILE, [])
    seen     = {(s["roll"].strip().lower(), s["section"]) for s in existing}
    added, skipped, errors = 0, 0, []
    for s in new_list:
        roll    = str(s.get("roll",    "")).strip()
        name    = str(s.get("name",    "")).strip()
        section = str(s.get("section", "")).strip()
        if not roll or not name or not section:
            skipped += 1; errors.append(f"Empty field: {s}"); continue
        if section not in get_sections():
            skipped += 1; errors.append(f"Unknown section '{section}' for {roll}"); continue
        key = (roll.lower(), section)
        if key in seen:
            skipped += 1; errors.append(f"Duplicate: {roll} in {section}"); continue
        existing.append({"id": str(uuid.uuid4())[:12], "roll": roll,
                         "name": name, "section": section})
        seen.add(key); added += 1
    for i, s in enumerate(existing, 1):
        s["sno"] = i
    save_json(STUDENTS_FILE, existing)
    if added > 0:
        background_backup("students-added")
    return jsonify({"added": added, "skipped": skipped, "errors": errors[:10]})

@app.route("/api/students/<sid>", methods=["DELETE"])
@login_required
def delete_student(sid):
    # Check remove lock — only admin can bypass
    if session.get("role") != "admin":
        cfg = get_config()
        if cfg.get("remove_locked", False):
            return jsonify({"error": "Remove is locked by admin."}), 403
    existing = [s for s in load_json(STUDENTS_FILE, []) if s["id"] != sid]
    for i, s in enumerate(existing, 1):
        s["sno"] = i
    save_json(STUDENTS_FILE, existing)
    background_backup("student-deleted")
    return jsonify({"ok": True})

# ── Excel template ─────────────────────────────────────────────────────────────
@app.route("/api/students/template")
@login_required
def excel_template():
    import openpyxl
    from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
    wb = openpyxl.Workbook(); ws = wb.active; ws.title = "Students"
    thin  = Side(style="thin", color="AAAAAA")
    bdr   = Border(left=thin, right=thin, top=thin, bottom=thin)
    hfill = PatternFill("solid", fgColor="16213E")
    hfont = Font(bold=True, color="FFFFFF", name="Calibri", size=11)
    dfont = Font(name="Calibri", size=10)
    for col, h in enumerate(["S.No","Register Number","Name of the Student","Section"], 1):
        c = ws.cell(row=1, column=col, value=h)
        c.fill=hfill; c.font=hfont; c.border=bdr
        c.alignment=Alignment(horizontal="center", vertical="center")
    for row in [[1,"71812345","Arjun Kumar","CSE-A"],[2,"71812346","Divya S","CSE-B"],
                [3,"71812347","Priya R","AI&DS-A"],[4,"71812348","Karthik M","ECE-A"],
                [5,"71812349","Meena P","IT-A"],[6,"71812350","Ravi T","AERO"],[7,"71812351","Anitha K","MECH"]]:
        ws.append(row); ri=ws.max_row
        for col in range(1,5):
            c=ws.cell(row=ri,column=col); c.font=dfont; c.border=bdr
            c.alignment=Alignment(horizontal="left" if col==3 else "center",vertical="center")
    ws.column_dimensions["A"].width=7; ws.column_dimensions["B"].width=20
    ws.column_dimensions["C"].width=32; ws.column_dimensions["D"].width=14
    ws.row_dimensions[1].height=28
    ws2=wb.create_sheet("Valid Sections"); ws2.append(["Valid Section Codes"])
    ws2.cell(1,1).font=Font(bold=True,name="Calibri")
    for sec in get_sections(): ws2.append([sec])
    buf=io.BytesIO(); wb.save(buf); buf.seek(0)
    return send_file(buf,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        as_attachment=True, download_name="HIT_Student_Upload_Template.xlsx")

# ── Excel upload ───────────────────────────────────────────────────────────────
@app.route("/api/students/upload-excel", methods=["POST"])
@login_required
def upload_excel():
    import openpyxl
    if "file" not in request.files:
        return jsonify({"error":"No file uploaded"}), 400
    try:
        wb = openpyxl.load_workbook(request.files["file"], data_only=True)
        ws = wb.active
    except Exception as e:
        return jsonify({"error": str(e)}), 400
    existing = load_json(STUDENTS_FILE, [])
    seen     = {(s["roll"].strip().lower(), s["section"]) for s in existing}
    added, skipped, errors = 0, 0, []
    first = True
    for row in ws.iter_rows(values_only=True):
        if first:
            first=False
            v0=str(row[0] or "").strip().lower()
            if v0 in ("s.no","sno","#","sl no","serial"): continue
            v1=str(row[1] or "").strip().lower()
            if v1 in ("register number","reg no","roll no","roll number"): continue
        if not any(row): continue
        try:
            roll=str(row[1] if len(row)>1 and row[1] else "").strip()
            name=str(row[2] if len(row)>2 and row[2] else "").strip()
            section=str(row[3] if len(row)>3 and row[3] else "").strip()
        except: skipped+=1; continue
        if not roll or not name or not section: skipped+=1; continue
        sec_match=next((s for s in get_sections() if s.lower()==section.lower()),None)
        if not sec_match:
            skipped+=1; errors.append(f"Unknown section '{section}' for {roll}"); continue
        key=(roll.lower(),sec_match)
        if key in seen: skipped+=1; continue
        existing.append({"id":str(uuid.uuid4())[:12],"roll":roll,"name":name,"section":sec_match})
        seen.add(key); added+=1
    for i,s in enumerate(existing,1): s["sno"]=i
    save_json(STUDENTS_FILE,existing)
    if added > 0:
        background_backup("excel-upload")
    return jsonify({"added":added,"skipped":skipped,"errors":errors[:10]})

# ══════════════════════════════════════════════════════════════════════════════
# ATTENDANCE
# ══════════════════════════════════════════════════════════════════════════════
@app.route("/api/attendance", methods=["GET"])
@login_required
def get_attendance():
    section=request.args.get("section",""); date=request.args.get("date",today()); sess=request.args.get("session","FN")
    return jsonify(load_json(att_file(section,date,sess),{}))

@app.route("/api/attendance", methods=["POST"])
@login_required
def save_attendance():
    body=request.get_json(force=True) or {}
    save_json(att_file(body.get("section",""),body.get("date",today()),body.get("session","FN")),body.get("records",{}))
    background_backup("attendance")
    return jsonify({"ok":True})

@app.route("/api/attendance/summary")
@login_required
def att_summary():
    date=request.args.get("date",today()); students=load_json(STUDENTS_FILE,[])
    result={}
    for sec in get_sections():
        ids={s["id"] for s in students if s["section"]==sec}; strength=len(ids)
        info={"strength":strength,"FN":{},"AN":{}}
        for sess in ["FN","AN"]:
            data=load_json(att_file(sec,date,sess),{})
            present=sum(1 for sid,v in data.items() if sid in ids and v=="P")
            absent =sum(1 for sid,v in data.items() if sid in ids and v=="A")
            marked =present+absent
            info[sess]={"present":present,"absent":absent,"marked":marked,"unmarked":strength-marked}
        result[sec]=info
    return jsonify({"date":date,"sections":result})

# ══════════════════════════════════════════════════════════════════════════════
# REPORTS
# ══════════════════════════════════════════════════════════════════════════════
def _compute_date_report(date, sess_mode, sec_filter):
    students=load_json(STUDENTS_FILE,[]); targets=get_sections() if sec_filter=="ALL" else [sec_filter]
    result=[]
    for sec in targets:
        sec_students=sorted([s for s in students if s["section"]==sec],key=lambda x:x["roll"])
        strength=len(sec_students); id_map={s["id"]:s for s in sec_students}
        fn_data=load_json(att_file(sec,date,"FN"),{}); an_data=load_json(att_file(sec,date,"AN"),{})
        fn_abs=set(); an_abs=set(); fn_present=fn_absent_cnt=fn_total=0; an_present=an_absent_cnt=an_total=0
        for s in sec_students:
            fv=fn_data.get(s["id"])
            if fv in("P","A"):
                fn_total+=1
                if fv=="P": fn_present+=1
                else: fn_abs.add(s["id"]); fn_absent_cnt+=1
            av=an_data.get(s["id"])
            if av in("P","A"):
                an_total+=1
                if av=="P": an_present+=1
                else: an_abs.add(s["id"]); an_absent_cnt+=1
        absent_ids=fn_abs if sess_mode=="FN" else an_abs if sess_mode=="AN" else fn_abs|an_abs
        absent_rolls=sorted([id_map[i]["roll"] for i in absent_ids if i in id_map])
        absent_short=[r[-3:].lstrip("0") or "0" for r in absent_rolls]
        absent_count=len(absent_ids); present_count=strength-absent_count
        # separate FN-only and AN-only absent roll lists (used in BOTH/combined mode)
        fn_absent_rolls=sorted([id_map[i]["roll"] for i in fn_abs if i in id_map])
        an_absent_rolls=sorted([id_map[i]["roll"] for i in an_abs if i in id_map])
        fn_absent_short=[r[-3:].lstrip("0") or "0" for r in fn_absent_rolls]
        an_absent_short=[r[-3:].lstrip("0") or "0" for r in an_absent_rolls]
        result.append({"section":sec,"strength":strength,"present":present_count,"absent":absent_count,
            "pct":round(present_count/strength*100,1) if strength else 0,
            "absent_short":absent_short,"absent_rolls":absent_rolls,
            "fn_absent_short":fn_absent_short,"an_absent_short":an_absent_short,
            "fn_present":fn_present,"fn_absent":fn_absent_cnt,"fn_total":fn_total,
            "an_present":an_present,"an_absent":an_absent_cnt,"an_total":an_total})
    total_strength=sum(r["strength"] for r in result); total_absent=sum(r["absent"] for r in result)
    total_present=total_strength-total_absent
    return {"date":date,"session":sess_mode,"section_filter":sec_filter,"sections":result,
        "total_strength":total_strength,"total_present":total_present,"total_absent":total_absent,
        "overall_pct":round(total_present/total_strength*100,1) if total_strength else 0}

@app.route("/api/report/date")
@login_required
def report_date():
    date=request.args.get("date",today()); sess_mode=request.args.get("session","BOTH"); sec_filter=request.args.get("section","ALL")
    data = _compute_date_report(date, sess_mode, sec_filter)
    return jsonify(data)

def write_date_report_sheet(ws, data, sess_mode):
    """Write the daily FN/AN/Combined attendance report (all sections or one) to a worksheet."""
    from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
    from openpyxl.utils import get_column_letter

    cfg = get_config()
    thin  = Side(style="thin", color="AAAAAA")
    bdr   = Border(left=thin, right=thin, top=thin, bottom=thin)
    navy_fill = PatternFill("solid", fgColor="16213E")
    header_font = Font(bold=True, color="FFFFFF", size=10.5)
    title_font  = Font(bold=True, size=13, color="16213E")
    sub_font    = Font(bold=True, size=10.5, color="1B2233")
    small_font  = Font(size=9.5, color="6B7280")
    data_font   = Font(size=10)
    good_font   = Font(size=10, color="1E7A52", bold=True)
    bad_font    = Font(size=10, color="B23A48")

    sess_label = {"FN":"Forenoon (FN)","AN":"Afternoon (AN)","BOTH":"FN + AN Combined"}[sess_mode]
    is_both = (sess_mode == "BOTH")
    ncols = 8 if is_both else 6

    r = 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value=cfg.get("college_name","HINDUSTHAN INSTITUTE OF TECHNOLOGY").upper())
    c.font = title_font; c.alignment = Alignment(horizontal="center"); r += 1

    dept_name = cfg.get("department_name","")
    if dept_name:
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
        c = ws.cell(row=r, column=1, value=dept_name.upper())
        c.font = sub_font; c.alignment = Alignment(horizontal="center"); r += 1

    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1,
        value=f"Academic Year {cfg.get('academic_year','')} — First Year ({cfg.get('semester','')} Semester)")
    c.font = small_font; c.alignment = Alignment(horizontal="center"); r += 1

    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value="ABSENTEES REPORT")
    c.font = Font(bold=True, size=11.5, color="16213E"); c.alignment = Alignment(horizontal="center"); r += 1

    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value=f"Date: {data['date']}   |   Session: {sess_label}")
    c.font = small_font; c.alignment = Alignment(horizontal="center"); r += 2

    if is_both:
        headers = ["Section","Total Strength","FN Present","FN Absent","AN Present","AN Absent","Att. %","Absent Roll Nos (FN / AN, last 3 digits)"]
    else:
        headers = ["Section","Total Strength","Present","Absent","Att. %","Absent Roll Nos (last 3 digits)"]
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=r, column=col, value=h)
        cell.fill = navy_fill; cell.font = header_font; cell.border = bdr
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    header_row = r
    r += 1

    for row in data["sections"]:
        if is_both:
            absent_txt = f"FN: {', '.join(row['fn_absent_short']) or '—'}  /  AN: {', '.join(row['an_absent_short']) or '—'}"
            vals = [row["section"], row["strength"], row["fn_present"], row["fn_absent"],
                    row["an_present"], row["an_absent"],
                    (f"{row['pct']}%" if row["strength"] else "—"), absent_txt]
        else:
            absent_txt = ", ".join(row["absent_short"]) or "All Present"
            vals = [row["section"], row["strength"], row["present"], row["absent"],
                    (f"{row['pct']}%" if row["strength"] else "—"), absent_txt]
        for col, v in enumerate(vals, 1):
            cell = ws.cell(row=r, column=col, value=v)
            cell.border = bdr
            cell.alignment = Alignment(horizontal="left" if col == ncols else "center", vertical="center", wrap_text=(col==ncols))
            cell.font = data_font
        r += 1

    # Totals row
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=2)
    c = ws.cell(row=r, column=1, value=f"TOTAL — Strength: {data['total_strength']}")
    c.font = Font(bold=True, size=10.5)
    ws.merge_cells(start_row=r, start_column=3, end_row=r, end_column=ncols)
    c2 = ws.cell(row=r, column=3,
        value=f"Present: {data['total_present']}   Absent: {data['total_absent']}   Overall %: {data['overall_pct']}%")
    c2.font = Font(bold=True, size=10.5, color="16213E")
    r += 3

    ws.cell(row=r, column=2, value="_______________________").font = small_font
    if ncols >= 6:
        ws.cell(row=r, column=min(ncols-1, 6), value="_______________________").font = small_font
    r += 1
    ws.cell(row=r, column=2, value="Class Adviser").font = sub_font
    if ncols >= 6:
        ws.cell(row=r, column=min(ncols-1, 6), value="HOD").font = sub_font

    widths = [12, 12, 12, 12, 12, 12, 10, 40] if is_both else [12, 12, 10, 10, 9, 40]
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w
    ws.row_dimensions[header_row].height = 32

@app.route("/api/report/date/excel")
@login_required
def report_date_excel():
    import openpyxl
    date      = request.args.get("date", today())
    sess_mode = request.args.get("session", "BOTH")
    sec_filter= request.args.get("section", "ALL")
    data = _compute_date_report(date, sess_mode, sec_filter)

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = (sec_filter if sec_filter != "ALL" else "All Sections")[:31]
    write_date_report_sheet(ws, data, sess_mode)

    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    fname = f"HIT_Absentees_{sec_filter}_{date}_{sess_mode}.xlsx".replace("&","and")
    return send_file(buf,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        as_attachment=True, download_name=fname)

def compute_range_data(section, from_dt, to_dt):
    """
    Core calculation used by both the JSON range-report endpoint and the
    Excel export. Returns dict with per-student hour & day based attendance,
    using the configurable FN/AN hour weights from settings.
    A "day present" only counts when BOTH FN and AN are marked Present.
    """
    cfg = get_config()
    fn_hours = float(cfg.get("fn_hours", 4))
    an_hours = float(cfg.get("an_hours", 3))
    day_hours = fn_hours + an_hours

    students = load_json(STUDENTS_FILE, [])
    sec_students = sorted([s for s in students if s["section"] == section], key=lambda x: x["roll"])

    d1 = datetime.date.fromisoformat(from_dt)
    d2 = datetime.date.fromisoformat(to_dt)
    dates = []
    cur = d1
    while cur <= d2 and len(dates) < 366:
        dates.append(cur.isoformat())
        cur += datetime.timedelta(days=1)

    # tally[sid] = {hours_present, hours_total, days_present, days_total, sessions_present, sessions_total}
    tally = {s["id"]: {"hours_present": 0.0, "hours_total": 0.0,
                       "days_present": 0, "days_total": 0,
                       "sessions_present": 0, "sessions_total": 0} for s in sec_students}

    working_days = 0
    for date in dates:
        fn_data = load_json(att_file(section, date, "FN"), {})
        an_data = load_json(att_file(section, date, "AN"), {})
        if not fn_data and not an_data:
            continue  # no attendance taken this date at all — not a working day
        working_days += 1
        for s in sec_students:
            sid = s["id"]
            fv = fn_data.get(sid)
            av = an_data.get(sid)
            day_marked = False
            both_present = True

            if fv in ("P", "A"):
                day_marked = True
                tally[sid]["hours_total"] += fn_hours
                tally[sid]["sessions_total"] += 1
                if fv == "P":
                    tally[sid]["hours_present"] += fn_hours
                    tally[sid]["sessions_present"] += 1
                else:
                    both_present = False
            else:
                both_present = False

            if av in ("P", "A"):
                day_marked = True
                tally[sid]["hours_total"] += an_hours
                tally[sid]["sessions_total"] += 1
                if av == "P":
                    tally[sid]["hours_present"] += an_hours
                    tally[sid]["sessions_present"] += 1
                else:
                    both_present = False
            else:
                both_present = False

            if day_marked:
                tally[sid]["days_total"] += 1
                if both_present:
                    tally[sid]["days_present"] += 1

    rows = []
    for s in sec_students:
        t = tally[s["id"]]
        hour_pct = round(t["hours_present"] / t["hours_total"] * 100, 1) if t["hours_total"] else None
        day_pct  = round(t["days_present"]  / t["days_total"]  * 100, 1) if t["days_total"]  else None
        rows.append({
            "sno": s["sno"], "roll": s["roll"], "name": s["name"],
            "hours_present": t["hours_present"], "hours_total": t["hours_total"], "hour_pct": hour_pct,
            "days_present": t["days_present"], "days_total": t["days_total"], "day_pct": day_pct,
            "sessions_present": t["sessions_present"], "sessions_total": t["sessions_total"],
            # kept for backward-compat with older frontend field names
            "present": t["sessions_present"], "total": t["sessions_total"], "pct": hour_pct,
        })
    return {"section": section, "from": from_dt, "to": to_dt, "rows": rows,
            "working_days": working_days, "fn_hours": fn_hours, "an_hours": an_hours, "day_hours": day_hours}

@app.route("/api/report/range")
@login_required
def report_range():
    section = request.args.get("section", get_sections()[0] if get_sections() else "")
    from_dt = request.args.get("from", today())
    to_dt   = request.args.get("to", today())
    return jsonify(compute_range_data(section, from_dt, to_dt))

# ══════════════════════════════════════════════════════════════════════════════
# SINGLE STUDENT REPORT — summary + day-by-day log
# ══════════════════════════════════════════════════════════════════════════════
def compute_student_report(student_id, from_dt, to_dt):
    cfg = get_config()
    fn_hours = float(cfg.get("fn_hours", 4))
    an_hours = float(cfg.get("an_hours", 3))

    students = load_json(STUDENTS_FILE, [])
    student  = next((s for s in students if s["id"] == student_id), None)
    if not student:
        return None

    section = student["section"]
    d1 = datetime.date.fromisoformat(from_dt)
    d2 = datetime.date.fromisoformat(to_dt)
    dates = []
    cur = d1
    while cur <= d2 and len(dates) < 366:
        dates.append(cur.isoformat())
        cur += datetime.timedelta(days=1)

    log = []
    hours_present = hours_total = 0.0
    days_present = days_total = 0
    sessions_present = sessions_total = 0
    working_days = 0

    for date in dates:
        fn_data = load_json(att_file(section, date, "FN"), {})
        an_data = load_json(att_file(section, date, "AN"), {})
        fv = fn_data.get(student_id)
        av = an_data.get(student_id)
        if fv not in ("P","A") and av not in ("P","A"):
            continue  # no attendance taken this date
        working_days += 1

        day_marked = False
        both_present = True

        if fv in ("P","A"):
            day_marked = True
            hours_total += fn_hours
            sessions_total += 1
            if fv == "P":
                hours_present += fn_hours
                sessions_present += 1
            else:
                both_present = False
        else:
            both_present = False

        if av in ("P","A"):
            day_marked = True
            hours_total += an_hours
            sessions_total += 1
            if av == "P":
                hours_present += an_hours
                sessions_present += 1
            else:
                both_present = False
        else:
            both_present = False

        if day_marked:
            days_total += 1
            if both_present:
                days_present += 1

        log.append({
            "date": date,
            "fn_status": fv or "—",
            "an_status": av or "—",
            "day_result": "Present" if both_present else ("Absent" if day_marked else "—"),
        })

    hour_pct = round(hours_present/hours_total*100,1) if hours_total else None
    day_pct  = round(days_present/days_total*100,1) if days_total else None

    return {
        "student": {"id": student["id"], "roll": student["roll"], "name": student["name"], "section": section},
        "from": from_dt, "to": to_dt, "working_days": working_days,
        "fn_hours": fn_hours, "an_hours": an_hours,
        "hours_present": hours_present, "hours_total": hours_total, "hour_pct": hour_pct,
        "days_present": days_present, "days_total": days_total, "day_pct": day_pct,
        "sessions_present": sessions_present, "sessions_total": sessions_total,
        "log": log,
    }

@app.route("/api/report/student")
@login_required
def report_student():
    student_id = request.args.get("student_id", "")
    from_dt = request.args.get("from", today())
    to_dt   = request.args.get("to", today())
    if not student_id:
        return jsonify({"error": "student_id required"}), 400
    data = compute_student_report(student_id, from_dt, to_dt)
    if data is None:
        return jsonify({"error": "Student not found"}), 404
    return jsonify(data)

# ══════════════════════════════════════════════════════════════════════════════
# EXCEL REPORT EXPORT (Date-Range, Hour & Day based)
# ══════════════════════════════════════════════════════════════════════════════
def write_range_sheet(ws, section, data, min_pct=None, filter_mode="highlight"):
    """
    Write one section's hour/day-based attendance report onto an openpyxl worksheet.
    filter_mode: "highlight" (show all, mark rows below min_pct) or
                 "only" (only include rows below min_pct)
    """
    from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
    from openpyxl.utils import get_column_letter

    cfg = get_config()
    thin  = Side(style="thin", color="AAAAAA")
    bdr   = Border(left=thin, right=thin, top=thin, bottom=thin)
    navy_fill = PatternFill("solid", fgColor="16213E")
    gold_fill = PatternFill("solid", fgColor="FFF4E0")
    bad_fill  = PatternFill("solid", fgColor="FBEAEC")
    header_font = Font(bold=True, color="FFFFFF", size=10.5)
    title_font  = Font(bold=True, size=13, color="16213E")
    sub_font    = Font(bold=True, size=10.5, color="1B2233")
    small_font  = Font(size=9.5, color="6B7280")
    data_font   = Font(size=10)
    bad_font    = Font(size=10, color="B23A48", bold=True)

    ncols = 10
    r = 1
    # ── Heading ──
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value=cfg.get("college_name","HINDUSTHAN INSTITUTE OF TECHNOLOGY").upper())
    c.font = title_font; c.alignment = Alignment(horizontal="center")
    r += 1
    dept_name = cfg.get("department_name","")
    if dept_name:
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
        c = ws.cell(row=r, column=1, value=dept_name.upper())
        c.font = sub_font; c.alignment = Alignment(horizontal="center")
        r += 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1,
        value=f"Academic Year {cfg.get('academic_year','')} — First Year ({cfg.get('semester','')} Semester)")
    c.font = small_font; c.alignment = Alignment(horizontal="center")
    r += 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value="ATTENDANCE REPORT — DATE RANGE (HOUR & DAY BASIS)")
    c.font = Font(bold=True, size=11.5, color="16213E"); c.alignment = Alignment(horizontal="center")
    r += 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1,
        value=f"Section: {section}   |   Period: {data['from']} to {data['to']}   |   Working Days: {data['working_days']}   |   FN Hours/day: {data['fn_hours']}   AN Hours/day: {data['an_hours']}")
    c.font = small_font; c.alignment = Alignment(horizontal="center")
    r += 2

    headers = ["S.No","Register No.","Name of the Student",
               "Hours Present","Total Hours","Hours %",
               "Days Present","Total Days","Days %","Remarks"]
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=r, column=col, value=h)
        cell.fill = navy_fill; cell.font = header_font; cell.border = bdr
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    header_row = r
    r += 1

    rows = data["rows"]
    if min_pct is not None and filter_mode == "only":
        rows = [row for row in rows if row["hour_pct"] is not None and row["hour_pct"] < min_pct]

    for row in rows:
        below = (min_pct is not None and row["hour_pct"] is not None and row["hour_pct"] < min_pct)
        vals = [row["sno"], row["roll"], row["name"],
                row["hours_present"], row["hours_total"],
                (f"{row['hour_pct']}%" if row["hour_pct"] is not None else "—"),
                row["days_present"], row["days_total"],
                (f"{row['day_pct']}%" if row["day_pct"] is not None else "—"),
                ("BELOW THRESHOLD" if below else "")]
        for col, v in enumerate(vals, 1):
            cell = ws.cell(row=r, column=col, value=v)
            cell.border = bdr
            cell.alignment = Alignment(horizontal="center" if col != 3 else "left", vertical="center")
            if below:
                cell.fill = bad_fill
                cell.font = bad_font
            else:
                cell.font = data_font
        r += 1

    if not rows:
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
        ws.cell(row=r, column=1, value="No students match the selected filter.").font = small_font
        r += 1

    r += 2
    # ── Signature row ──
    ws.cell(row=r, column=2, value="_______________________").font = small_font
    ws.cell(row=r, column=7, value="_______________________").font = small_font
    r += 1
    ws.cell(row=r, column=2, value="Class Adviser").font = sub_font
    ws.cell(row=r, column=7, value="HOD").font = sub_font

    # column widths
    widths = [6, 16, 26, 12, 11, 9, 11, 10, 9, 15]
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w
    ws.row_dimensions[header_row].height = 30

@app.route("/api/report/range/excel")
@login_required
def report_range_excel():
    import openpyxl
    section  = request.args.get("section", get_sections()[0] if get_sections() else "")
    from_dt  = request.args.get("from", today())
    to_dt    = request.args.get("to", today())
    min_pct  = request.args.get("min_pct", "")
    filter_mode = request.args.get("filter_mode", "highlight")  # highlight | only
    min_pct_val = None
    if min_pct not in ("", None):
        try: min_pct_val = float(min_pct)
        except ValueError: pass

    data = compute_range_data(section, from_dt, to_dt)
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = section[:31]
    write_range_sheet(ws, section, data, min_pct_val, filter_mode)

    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    fname = f"HIT_Attendance_{section}_{from_dt}_to_{to_dt}.xlsx".replace("&","and")
    return send_file(buf,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        as_attachment=True, download_name=fname)

@app.route("/api/report/range/excel-all")
@login_required
def report_range_excel_all():
    """All 12 sections, one Excel file, one sheet per section (sheet name = section)."""
    import openpyxl
    from_dt  = request.args.get("from", today())
    to_dt    = request.args.get("to", today())
    min_pct  = request.args.get("min_pct", "")
    filter_mode = request.args.get("filter_mode", "highlight")
    min_pct_val = None
    if min_pct not in ("", None):
        try: min_pct_val = float(min_pct)
        except ValueError: pass

    wb = openpyxl.Workbook()
    wb.remove(wb.active)  # remove default blank sheet
    for sec in get_sections():
        data = compute_range_data(sec, from_dt, to_dt)
        safe_name = sec.replace("&", "and")[:31]
        ws = wb.create_sheet(title=safe_name)
        write_range_sheet(ws, sec, data, min_pct_val, filter_mode)

    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    fname = f"HIT_Attendance_AllSections_{from_dt}_to_{to_dt}.xlsx"
    return send_file(buf,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        as_attachment=True, download_name=fname)

# ══════════════════════════════════════════════════════════════════════════════
# MARKS
# ══════════════════════════════════════════════════════════════════════════════
def _normalize_marks_data(data):
    """Returns the subject-based marks file in the current two-component shape:
    {test_max, assignment_max, component_a_label, component_a_max,
     component_b_label, component_b_max, records:{sid:{test,assignment,component_a,component_b,absent}}}
    Transparently upgrades older single-component saves (component3/component3_label)
    so nothing that was already entered gets lost."""
    if not isinstance(data, dict):
        data = {}
    if "component3_label" in data or any("component3" in (r or {}) for r in data.get("records", {}).values()):
        old_records = data.get("records", {}) or {}
        new_records = {}
        for sid, rec in old_records.items():
            rec = rec or {}
            new_records[sid] = {
                "test": rec.get("test"),
                "assignment": rec.get("assignment"),
                "component_a": rec.get("component3"),
                "component_b": None,
                "absent": bool(rec.get("absent")),
            }
        return {
            "test_max": data.get("test_max", 100),
            "assignment_max": data.get("assignment_max", 20),
            "component_a_label": data.get("component3_label") or "Seminar",
            "component_a_max": data.get("component_a_max", 20),
            "component_b_label": data.get("component_b_label") or "",
            "component_b_max": data.get("component_b_max", 0),
            "records": new_records,
        }
    return {
        "test_max": data.get("test_max", 100),
        "assignment_max": data.get("assignment_max", 20),
        "component_a_label": data.get("component_a_label") or "Seminar",
        "component_a_max": data.get("component_a_max", 10),
        "component_b_label": data.get("component_b_label") or "Quiz",
        "component_b_max": data.get("component_b_max", 10),
        "records": data.get("records", {}) or {},
    }

@app.route("/api/marks")
@login_required
def get_marks():
    section = request.args.get("section","")
    exam    = request.args.get("exam","CA1")
    subject = request.args.get("subject","")
    raw = load_json(marks_file(section, exam, subject), {})
    if subject:
        return jsonify(_normalize_marks_data(raw))
    return jsonify(raw)

@app.route("/api/marks", methods=["POST"])
@login_required
def save_marks():
    body    = request.get_json(force=True) or {}
    section = body.get("section","")
    exam    = body.get("exam","CA1")
    subject = body.get("subject","")
    payload = body.get("records", {})
    if subject and isinstance(payload, dict):
        # Defensive server-side clamp — mirrors the max-marks caps enforced in the UI,
        # so a bypassed/older client can never save a mark above its configured maximum.
        def clamp(v, mx):
            try:
                v = float(v)
            except (TypeError, ValueError):
                return 0
            try:
                mx = float(mx)
            except (TypeError, ValueError):
                mx = 0
            return max(0, min(v, mx)) if mx else max(0, v)
        tmax = payload.get("test_max", 100)
        amax = payload.get("assignment_max", 20)
        camax = payload.get("component_a_max", 10)
        cbmax = payload.get("component_b_max", 10)
        for sid, rec in (payload.get("records") or {}).items():
            if not rec or rec.get("absent"):
                continue
            if rec.get("test") is not None:       rec["test"] = clamp(rec["test"], tmax)
            if rec.get("assignment") is not None:  rec["assignment"] = clamp(rec["assignment"], amax)
            if rec.get("component_a") is not None: rec["component_a"] = clamp(rec["component_a"], camax)
            if rec.get("component_b") is not None: rec["component_b"] = clamp(rec["component_b"], cbmax)
    save_json(marks_file(section, exam, subject), payload)
    background_backup("marks")
    return jsonify({"ok":True})

# ── CA Marks: component calculation, Excel report, slow-learner scan ──────────
def compute_mark_result(rec, pass_mark, test_max=100):
    """rec = {"test":0-test_max,"assignment":0-assignment_max,
              "component_a":0-component_a_max,"component_b":0-component_b_max,"absent":bool}
    Test is scaled test_max -> 60 pts, Total = test_scaled + assignment + component_a + component_b.
    Marking a student ABSENT only removes the written-test component (test/test_scaled show
    as AB) — Assignment, Component A and Component B still count normally and are NOT zeroed.
    Distinguishes three states: not yet entered (rec is None, status '—'), absent for the
    test (status 'AB', excluded from pass/fail counts), and a normal entered mark (Pass/Fail)."""
    if rec is None:
        return {"absent": False, "entered": False, "test": None, "test_scaled": None,
                "assignment": None, "component_a": None, "component_b": None,
                "total": None, "status": "—"}
    def num(v):
        try:
            return float(v)
        except (TypeError, ValueError):
            return 0.0
    absent     = bool(rec.get("absent"))
    assignment = num(rec.get("assignment"))
    comp_a     = num(rec.get("component_a"))
    comp_b     = num(rec.get("component_b"))
    if absent:
        test, test_scaled_display, test_scaled_calc = None, None, 0.0
    else:
        test = num(rec.get("test"))
        test_scaled_display = round(test * 60 / test_max, 1) if test_max else 0.0
        test_scaled_calc = test_scaled_display
    total  = round(test_scaled_calc + assignment + comp_a + comp_b, 1)
    status = "AB" if absent else ("Pass" if total >= pass_mark else "Fail")
    return {"absent": absent, "entered": True, "test": test, "test_scaled": test_scaled_display,
            "assignment": assignment, "component_a": comp_a, "component_b": comp_b,
            "total": total, "status": status}

def write_marks_sheet(ws, section, exam, subj_name, subj_code, md, students, pass_mark):
    """md = normalized marks data dict (see _normalize_marks_data): test_max, assignment_max,
    component_a_label/max, component_b_label/max, records."""
    from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
    from openpyxl.utils import get_column_letter
    cfg = get_config()
    thin  = Side(style="thin", color="AAAAAA")
    bdr   = Border(left=thin, right=thin, top=thin, bottom=thin)
    navy_fill = PatternFill("solid", fgColor="16213E")
    good_fill = PatternFill("solid", fgColor="E8F5EE")
    bad_fill  = PatternFill("solid", fgColor="FBEAEC")
    grey_fill = PatternFill("solid", fgColor="F4F3EF")
    header_font = Font(bold=True, color="FFFFFF", size=10)
    title_font  = Font(bold=True, size=13, color="16213E")
    sub_font    = Font(bold=True, size=10.5, color="1B2233")
    small_font  = Font(size=9.5, color="6B7280")
    data_font   = Font(size=10)
    good_font   = Font(size=10, color="1E7A52", bold=True)
    bad_font    = Font(size=10, color="B23A48", bold=True)
    grey_font   = Font(size=10, color="6B7280", italic=True)

    test_max = md.get("test_max", 100); amax = md.get("assignment_max", 20)
    ca_label = md.get("component_a_label") or "Comp A"; ca_max = md.get("component_a_max", 10)
    cb_label = md.get("component_b_label") or "Comp B"; cb_max = md.get("component_b_max", 10)
    total_max = 60 + amax + ca_max + cb_max
    records = md.get("records", {})

    ncols = 10
    r = 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value=cfg.get("college_name","HINDUSTHAN INSTITUTE OF TECHNOLOGY").upper())
    c.font = title_font; c.alignment = Alignment(horizontal="center"); r += 1
    dept_name = cfg.get("department_name","")
    if dept_name:
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
        c = ws.cell(row=r, column=1, value=dept_name.upper())
        c.font = sub_font; c.alignment = Alignment(horizontal="center"); r += 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value=f"Academic Year {cfg.get('academic_year','')} — {cfg.get('semester','')} Semester")
    c.font = small_font; c.alignment = Alignment(horizontal="center"); r += 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    title = f"{exam} — INTERNAL ASSESSMENT REPORT"
    c = ws.cell(row=r, column=1, value=title)
    c.font = Font(bold=True, size=11.5, color="16213E"); c.alignment = Alignment(horizontal="center"); r += 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    subj_line = f"Section: {section}   |   Subject: {subj_name} ({subj_code})" if subj_code else f"Section: {section}"
    c = ws.cell(row=r, column=1, value=subj_line)
    c.font = small_font; c.alignment = Alignment(horizontal="center"); r += 2

    headers = ["S.No","Register No.","Name of the Student",
               f"Test ({test_max:g})", "Test Scaled (60)", f"Assignment ({amax:g})",
               f"{ca_label} ({ca_max:g})", f"{cb_label} ({cb_max:g})",
               f"Total ({total_max:g})", "Result"]
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=r, column=col, value=h)
        cell.fill = navy_fill; cell.font = header_font; cell.border = bdr
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    header_row = r; r += 1

    appeared = 0; passed = 0; absent_ct = 0
    for i, s in enumerate(students, 1):
        rec = records.get(s["id"])
        res = compute_mark_result(rec, pass_mark, test_max)
        if res["status"] == "—":
            vals = [i, s["roll"], s["name"], "—", "—", "—", "—", "—", "—", "Not entered"]
            fill, font = grey_fill, grey_font
        elif res["status"] == "AB":
            absent_ct += 1
            # Absent only removes the written-test component — Assignment/Component A/B
            # still count and are shown as entered, per the school's marking policy.
            vals = [i, s["roll"], s["name"], "AB", "AB", res["assignment"], res["component_a"], res["component_b"], res["total"], "AB"]
            fill, font = grey_fill, grey_font
        else:
            appeared += 1
            if res["status"] == "Pass":
                passed += 1
            vals = [i, s["roll"], s["name"], res["test"], res["test_scaled"],
                     res["assignment"], res["component_a"], res["component_b"], res["total"], res["status"]]
            fill  = good_fill if res["status"] == "Pass" else bad_fill
            font  = good_font if res["status"] == "Pass" else bad_font
        for col, v in enumerate(vals, 1):
            cell = ws.cell(row=r, column=col, value=v)
            cell.border = bdr
            cell.alignment = Alignment(horizontal="left" if col == 3 else "center", vertical="center")
            if col in (9, 10):
                cell.fill = fill; cell.font = font
            else:
                cell.font = grey_font if res["status"] in ("AB","—") else data_font
        r += 1

    if not students:
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
        ws.cell(row=r, column=1, value="No students in this section.").font = small_font
        r += 1

    r += 1
    result_pct = round((passed / appeared) * 100, 1) if appeared else 0.0
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=3)
    ws.cell(row=r, column=1, value=f"Strength: {len(students)}").font = sub_font
    ws.merge_cells(start_row=r, start_column=4, end_row=r, end_column=5)
    ws.cell(row=r, column=4, value=f"Appeared: {appeared}").font = sub_font
    ws.merge_cells(start_row=r, start_column=6, end_row=r, end_column=7)
    ws.cell(row=r, column=6, value=f"Absent (test): {absent_ct}").font = sub_font
    ws.merge_cells(start_row=r, start_column=8, end_row=r, end_column=10)
    pc = ws.cell(row=r, column=8, value=f"Result Percentage: {result_pct}%  ({passed}/{appeared} passed, ≥{pass_mark})")
    pc.font = Font(bold=True, size=11, color="1E7A52" if result_pct >= 50 else "B23A48")
    r += 2

    ws.cell(row=r, column=2, value="_______________________").font = small_font
    ws.cell(row=r, column=7, value="_______________________").font = small_font
    r += 1
    ws.cell(row=r, column=2, value="Staff In-Charge").font = sub_font
    ws.cell(row=r, column=7, value="HOD").font = sub_font

    widths = [6, 16, 26, 10, 12, 12, 13, 13, 11, 10]
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w
    ws.row_dimensions[header_row].height = 32

@app.route("/api/marks/export")
@login_required
def export_marks_excel():
    import openpyxl
    section = request.args.get("section", "")
    exam    = request.args.get("exam", "CA1")
    subject = request.args.get("subject", "")
    cfg = get_config()
    pass_mark = cfg.get("pass_mark", 50)
    students = sorted([s for s in load_json(STUDENTS_FILE, []) if s["section"] == section], key=lambda x: x["roll"])
    md = _normalize_marks_data(load_json(marks_file(section, exam, subject), {}))
    subj_name = subject
    for g in get_subject_groups():
        for s in g.get("subjects", []):
            if s["code"] == subject:
                subj_name = s["name"]

    wb = openpyxl.Workbook(); ws = wb.active; ws.title = section[:31]
    write_marks_sheet(ws, section, exam, subj_name, subject, md, students, pass_mark)
    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    fname = f"HIT_Marks_{safe(section)}_{safe(exam)}_{safe(subject) or 'General'}.xlsx"
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                      as_attachment=True, download_name=fname)

def write_slow_learners_sheet(ws, section, exam, threshold, rows):
    from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
    from openpyxl.utils import get_column_letter
    thin  = Side(style="thin", color="AAAAAA")
    bdr   = Border(left=thin, right=thin, top=thin, bottom=thin)
    navy_fill = PatternFill("solid", fgColor="16213E")
    bad_fill  = PatternFill("solid", fgColor="FBEAEC")
    header_font = Font(bold=True, color="FFFFFF", size=10.5)
    title_font  = Font(bold=True, size=12.5, color="16213E")
    small_font  = Font(size=9.5, color="6B7280")
    data_font   = Font(size=10)
    bad_font    = Font(size=10, color="B23A48", bold=True)

    ncols = 6
    r = 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value=f"SLOW LEARNERS — {section} — {exam} — Below {threshold}%")
    c.font = title_font; c.alignment = Alignment(horizontal="center"); r += 2

    headers = ["S.No","Subject","Register No.","Name of the Student","Total (100)","Status"]
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=r, column=col, value=h)
        cell.fill = navy_fill; cell.font = header_font; cell.border = bdr
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    header_row = r; r += 1

    for i, row in enumerate(rows, 1):
        vals = [i, row["subject"], row["roll"], row["name"], row["total"], row["status"]]
        for col, v in enumerate(vals, 1):
            cell = ws.cell(row=r, column=col, value=v)
            cell.border = bdr; cell.fill = bad_fill; cell.font = bad_font
            cell.alignment = Alignment(horizontal="left" if col in (2,4) else "center", vertical="center")
        r += 1
    if not rows:
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
        ws.cell(row=r, column=1, value="No students below threshold in this section.").font = small_font

    widths = [6, 24, 16, 26, 12, 10]
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w
    ws.row_dimensions[header_row].height = 30

@app.route("/api/marks/slow-learners")
@login_required
def marks_slow_learners():
    """One Excel workbook covering ALL sections — every subject in every section is
    scanned for the chosen exam, and any student scoring below the given threshold
    (excluding absentees) is listed on that section's sheet, plus a Summary sheet."""
    import openpyxl
    exam = request.args.get("exam", "CA1")
    try:
        threshold = float(request.args.get("threshold", "50"))
    except ValueError:
        threshold = 50.0
    cfg = get_config()
    pass_mark = cfg.get("pass_mark", 50)
    students = load_json(STUDENTS_FILE, [])

    wb = openpyxl.Workbook()
    ws_sum = wb.active; ws_sum.title = "Summary"
    from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
    from openpyxl.utils import get_column_letter
    thin = Side(style="thin", color="AAAAAA"); bdr = Border(left=thin,right=thin,top=thin,bottom=thin)
    navy_fill = PatternFill("solid", fgColor="16213E"); header_font = Font(bold=True, color="FFFFFF", size=10.5)
    ws_sum.merge_cells("A1:D1")
    ws_sum.cell(1,1,value=f"SLOW LEARNERS SUMMARY — {exam} — Below {threshold}%").font = Font(bold=True, size=13, color="16213E")
    ws_sum.cell(1,1).alignment = Alignment(horizontal="center")
    for col, h in enumerate(["Section","Subjects Scanned","Slow Learners Found","Sheet"], 1):
        cell = ws_sum.cell(3, col, value=h); cell.fill = navy_fill; cell.font = header_font; cell.border = bdr
        cell.alignment = Alignment(horizontal="center")
    sr = 4

    for sec in get_sections():
        subs = get_subjects_for_section(sec)
        sec_students = sorted([s for s in students if s["section"] == sec], key=lambda x: x["roll"])
        rows = []
        for subj in subs:
            md = _normalize_marks_data(load_json(marks_file(sec, exam, subj["code"]), {}))
            records = md.get("records", {})
            test_max = md.get("test_max", 100)
            for s in sec_students:
                res = compute_mark_result(records.get(s["id"]), pass_mark, test_max)
                if res["status"] in ("AB","—") or res["total"] is None:
                    continue
                if res["total"] < threshold:
                    rows.append({"subject": f"{subj['name']} ({subj['code']})", "roll": s["roll"],
                                 "name": s["name"], "total": res["total"], "status": res["status"]})
        safe_name = re.sub(r"[\[\]:*?/\\]", "_", sec)[:31]
        vals = [sec, len(subs), len(rows), safe_name if (subs and rows) else "—"]
        for col, v in enumerate(vals, 1):
            cell = ws_sum.cell(sr, col, value=v); cell.border = bdr
            cell.alignment = Alignment(horizontal="center")
        sr += 1
        if subs and rows:
            ws = wb.create_sheet(title=safe_name)
            write_slow_learners_sheet(ws, sec, exam, threshold, rows)

    widths = [16, 16, 18, 14]
    for i, w in enumerate(widths, 1):
        ws_sum.column_dimensions[get_column_letter(i)].width = w

    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    fname = f"HIT_SlowLearners_{safe(exam)}_below{int(threshold)}pct.xlsx"
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                      as_attachment=True, download_name=fname)

# ── Consolidated semester marklist (all subjects x all exams, per section) ────
def write_consolidated_section_sheet(ws, section, students, subs, exams, pass_mark):
    from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
    from openpyxl.utils import get_column_letter
    cfg = get_config()
    thin  = Side(style="thin", color="AAAAAA")
    bdr   = Border(left=thin, right=thin, top=thin, bottom=thin)
    navy_fill = PatternFill("solid", fgColor="16213E")
    subj_fill = PatternFill("solid", fgColor="C9973A")
    good_fill = PatternFill("solid", fgColor="E8F5EE")
    bad_fill  = PatternFill("solid", fgColor="FBEAEC")
    grey_fill = PatternFill("solid", fgColor="F4F3EF")
    header_font = Font(bold=True, color="FFFFFF", size=9)
    subj_font   = Font(bold=True, color="FFFFFF", size=11)
    title_font  = Font(bold=True, size=13, color="16213E")
    sub_font    = Font(bold=True, size=10.5, color="1B2233")
    small_font  = Font(size=9.5, color="6B7280")
    data_font   = Font(size=9.5)
    good_font   = Font(size=9.5, color="1E7A52", bold=True)
    bad_font    = Font(size=9.5, color="B23A48", bold=True)
    grey_font   = Font(size=9.5, color="6B7280", italic=True)

    ncols = max(3 + len(exams) * 6, 8)
    r = 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value=cfg.get("college_name","HINDUSTHAN INSTITUTE OF TECHNOLOGY").upper())
    c.font = title_font; c.alignment = Alignment(horizontal="center"); r += 1
    dept_name = cfg.get("department_name","")
    if dept_name:
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
        c = ws.cell(row=r, column=1, value=dept_name.upper())
        c.font = sub_font; c.alignment = Alignment(horizontal="center"); r += 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value=f"Academic Year {cfg.get('academic_year','')} — {cfg.get('semester','')} Semester")
    c.font = small_font; c.alignment = Alignment(horizontal="center"); r += 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value=f"CONSOLIDATED SEMESTER MARKLIST — {section}")
    c.font = Font(bold=True, size=12, color="16213E"); c.alignment = Alignment(horizontal="center"); r += 2

    if not subs:
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
        ws.cell(row=r, column=1, value="No subject group configured for this section — nothing to consolidate.").font = small_font
        ws.column_dimensions["A"].width = 60
        return

    for subj in subs:
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
        c = ws.cell(row=r, column=1, value=f"  {subj['name']}  ({subj['code']})")
        c.fill = subj_fill; c.font = subj_font; c.alignment = Alignment(horizontal="left", vertical="center")
        r += 1

        head1, head2 = r, r + 1
        ws.merge_cells(start_row=head1, start_column=1, end_row=head2, end_column=1)
        ws.merge_cells(start_row=head1, start_column=2, end_row=head2, end_column=2)
        ws.merge_cells(start_row=head1, start_column=3, end_row=head2, end_column=3)
        for col, h in [(1,"S.No"),(2,"Register No."),(3,"Name of the Student")]:
            cell = ws.cell(row=head1, column=col, value=h)
            cell.fill = navy_fill; cell.font = header_font; cell.border = bdr
            cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
            ws.cell(row=head2, column=col).fill = navy_fill
            ws.cell(row=head2, column=col).border = bdr

        exam_data = {}
        col = 4
        for exam in exams:
            md = _normalize_marks_data(load_json(marks_file(section, exam, subj["code"]), {}))
            exam_data[exam] = md
            ws.merge_cells(start_row=head1, start_column=col, end_row=head1, end_column=col+5)
            hc = ws.cell(row=head1, column=col, value=exam)
            hc.fill = navy_fill; hc.font = header_font
            hc.alignment = Alignment(horizontal="center", vertical="center")
            for i in range(col, col+6):
                ws.cell(row=head1, column=i).fill = navy_fill
                ws.cell(row=head1, column=i).border = bdr
            sub_labels = [f"Test\n({md['test_max']:g})", "Scaled\n(60)", f"Assign.\n({md['assignment_max']:g})",
                          f"{md['component_a_label']}\n({md['component_a_max']:g})",
                          f"{md['component_b_label']}\n({md['component_b_max']:g})", "Total"]
            for j, lab in enumerate(sub_labels):
                cc = ws.cell(row=head2, column=col+j, value=lab)
                cc.fill = navy_fill; cc.font = header_font; cc.border = bdr
                cc.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
            col += 6
        ws.row_dimensions[head2].height = 32
        r = head2 + 1

        for i, s in enumerate(students, 1):
            cell = ws.cell(row=r, column=1, value=i); cell.border = bdr; cell.font = data_font
            cell.alignment = Alignment(horizontal="center")
            cell = ws.cell(row=r, column=2, value=s["roll"]); cell.border = bdr; cell.font = data_font
            cell.alignment = Alignment(horizontal="center")
            cell = ws.cell(row=r, column=3, value=s["name"]); cell.border = bdr; cell.font = data_font
            cell.alignment = Alignment(horizontal="left")
            col = 4
            for exam in exams:
                md = exam_data[exam]
                res = compute_mark_result(md["records"].get(s["id"]), pass_mark, md["test_max"])
                if res["status"] == "—":
                    vals = ["—","—","—","—","—","—"]; fill, font = None, grey_font
                elif res["status"] == "AB":
                    vals = ["AB","AB",res["assignment"],res["component_a"],res["component_b"],res["total"]]
                    fill, font = grey_fill, grey_font
                else:
                    vals = [res["test"], res["test_scaled"], res["assignment"], res["component_a"], res["component_b"], res["total"]]
                    fill = good_fill if res["status"] == "Pass" else bad_fill
                    font = good_font if res["status"] == "Pass" else bad_font
                for j, v in enumerate(vals):
                    cc = ws.cell(row=r, column=col+j, value=v); cc.border = bdr
                    cc.alignment = Alignment(horizontal="center")
                    if j == 5 and fill:
                        cc.fill = fill; cc.font = font
                    else:
                        cc.font = data_font if res["status"] not in ("AB","—") else grey_font
                col += 6
            r += 1
        r += 2

    widths = [6, 16, 26] + [9]*(len(exams)*6)
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w

@app.route("/api/marks/consolidated")
@login_required
def marks_consolidated():
    """One Excel workbook covering every section: for each subject configured on that
    section, every exam's full Test/Scaled/Assignment/Component/Total breakdown is laid
    out side by side — a full semester record in a single file, for backup and archive."""
    import openpyxl
    cfg = get_config()
    pass_mark = cfg.get("pass_mark", 50)
    exams = cfg.get("exams", ["CA1","CA2","CA3","Model"])
    students = load_json(STUDENTS_FILE, [])

    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    for sec in get_sections():
        subs = get_subjects_for_section(sec)
        sec_students = sorted([s for s in students if s["section"] == sec], key=lambda x: x["roll"])
        safe_name = re.sub(r"[\[\]:*?/\\]", "_", sec)[:31]
        ws = wb.create_sheet(title=safe_name)
        write_consolidated_section_sheet(ws, sec, sec_students, subs, exams, pass_mark)
    if not wb.sheetnames:
        wb.create_sheet(title="No Data")

    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    fname = f"HIT_Consolidated_Marklist_{safe(cfg.get('academic_year','semester'))}.xlsx"
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                      as_attachment=True, download_name=fname)

# ══════════════════════════════════════════════════════════════════════════════
# END-SEMESTER ANALYSIS
# ── University consolidated result PDFs (grade sheets) are uploaded per
# section+exam, parsed into structured records, then analysed: pass %,
# subject-wise performance, toppers, arrear lists, and an optional
# cross-check against the CA (internal) marks already in the system.
# ══════════════════════════════════════════════════════════════════════════════
GRADE_POINTS = {"O": 10, "A+": 9, "A": 8, "B+": 7, "B": 6, "C": 5, "U": 0}
VALID_GRADES = set(GRADE_POINTS.keys())

def get_subject_credit(cfg, code):
    try:
        return float(cfg.get("subject_credits", {}).get(code, 1))
    except (TypeError, ValueError):
        return 1.0

def parse_endsem_pdf(file_stream):
    """Parse a university consolidated end-semester grade sheet PDF.
    Handles multi-page sheets where the header row (S.No / Register Number /
    Name / <subject codes...>) repeats on every page. A blank cell for a
    subject means that student did not take that subject (e.g. an elective
    like NCC) and is NOT counted against them.
    Returns (subjects, records, warnings) where:
      subjects = ordered list of subject codes found across the whole PDF
      records  = [{"roll":..., "name":..., "grades": {code: grade_or_token}}]
      warnings = list of human-readable strings about ambiguous rows/cells
    """
    import pdfplumber
    subjects, seen_subjects = [], set()
    records = []
    warnings = []
    seen_rolls = set()
    with pdfplumber.open(file_stream) as pdf:
        for page_no, page in enumerate(pdf.pages, 1):
            for table in page.extract_tables():
                col_map = None  # [(col_index, subject_code), ...] once a header row is found
                for row in table:
                    if not row:
                        continue
                    first = (row[0] or "").strip().lower()
                    if first in ("s.no", "sno", "s no", "#"):
                        col_map = []
                        for idx, cell in enumerate(row):
                            if idx < 3:
                                continue
                            code = (cell or "").strip()
                            if not code:
                                continue
                            col_map.append((idx, code))
                            if code not in seen_subjects:
                                seen_subjects.add(code)
                                subjects.append(code)
                        continue
                    if col_map is None:
                        continue  # title/letterhead rows before the header on this table
                    roll = (row[1] or "").strip() if len(row) > 1 else ""
                    name = (row[2] or "").strip() if len(row) > 2 else ""
                    if not re.match(r"^\d{6,}$", roll) or not name:
                        continue  # signature line / blank spacer rows etc.
                    grades = {}
                    for idx, code in col_map:
                        val = (row[idx] or "").strip().upper() if idx < len(row) else ""
                        if not val:
                            continue  # not taken — leave the subject out for this student
                        if val not in VALID_GRADES:
                            warnings.append(f"Page {page_no}: unrecognised grade '{val}' for "
                                             f"{roll} in {code} — stored as-is, treated as non-pass.")
                        grades[code] = val
                    if roll in seen_rolls:
                        warnings.append(f"Duplicate register number {roll} on page {page_no} — kept the first occurrence.")
                        continue
                    seen_rolls.add(roll)
                    records.append({"roll": roll, "name": name, "grades": grades})
    if not records:
        warnings.append("No student rows could be read from this PDF. The layout may not match "
                         "the expected 'S.No / Register Number / Name / <subject codes>' table format.")
    return subjects, records, warnings

def compute_endsem_result(cfg, grades):
    """grades = {subject_code: grade_string}. Returns per-student computed result."""
    if not grades:
        return {"appeared": 0, "gpa": None, "arrears": [], "arrear_count": 0, "status": "—"}
    total_points, total_credits = 0.0, 0.0
    arrears = []
    for code, g in grades.items():
        credit = get_subject_credit(cfg, code)
        pts = GRADE_POINTS.get(g, 0)  # unrecognised tokens score 0, same as a fail
        total_points += pts * credit
        total_credits += credit
        if g == "U" or g not in GRADE_POINTS:
            arrears.append(code)
    gpa = round(total_points / total_credits, 2) if total_credits else None
    status = "Pass" if not arrears else f"Arrear ({len(arrears)})"
    return {"appeared": len(grades), "gpa": gpa, "arrears": arrears,
            "arrear_count": len(arrears), "status": status}

def _endsem_with_results(data):
    """Attach computed per-student results to a loaded endsem data dict."""
    cfg = get_config()
    out = dict(data)
    recs = {}
    for roll, rec in (data.get("records") or {}).items():
        rec = dict(rec)
        rec["result"] = compute_endsem_result(cfg, rec.get("grades", {}))
        recs[roll] = rec
    out["records"] = recs
    return out

@app.route("/api/endsem/list")
@login_required
def endsem_list():
    """List every uploaded (section, exam) result set, newest first."""
    out = []
    for key in db_list_keys("endsem/"):
        d = db_get(key, {})
        if not d:
            continue
        out.append({
            "section": d.get("section", ""), "exam": d.get("exam", ""),
            "uploaded_at": d.get("uploaded_at", ""),
            "student_count": len(d.get("records", {})),
            "subject_count": len(d.get("subjects", [])),
        })
    out.sort(key=lambda x: x.get("uploaded_at", ""), reverse=True)
    return jsonify(out)

@app.route("/api/endsem")
@login_required
def endsem_get():
    section = request.args.get("section", "")
    exam    = request.args.get("exam", "")
    data = load_json(endsem_file(section, exam), None)
    if not data:
        return jsonify({"error": "No result uploaded for this section/exam."}), 404
    return jsonify(_endsem_with_results(data))

@app.route("/api/endsem/upload", methods=["POST"])
@admin_required
def endsem_upload():
    section = request.form.get("section", "").strip()
    exam    = request.form.get("exam", "").strip()
    if not section or not exam:
        return jsonify({"error": "Section and exam label are required."}), 400
    if section not in get_sections():
        return jsonify({"error": f"Unknown section '{section}'."}), 400
    if "file" not in request.files:
        return jsonify({"error": "No PDF file uploaded."}), 400
    f = request.files["file"]
    if not f.filename.lower().endswith(".pdf"):
        return jsonify({"error": "Please upload a PDF file."}), 400
    try:
        subjects, parsed, warnings = parse_endsem_pdf(f.stream)
    except Exception as e:
        return jsonify({"error": f"Could not read PDF: {e}"}), 400

    # Match parsed rows against existing students in this section by register number,
    # so results can later be cross-referenced with CA marks (which are keyed by student id).
    students = [s for s in load_json(STUDENTS_FILE, []) if s["section"] == section]
    by_roll = {s["roll"].strip().lower(): s for s in students}
    records, unmatched = {}, []
    for row in parsed:
        match = by_roll.get(row["roll"].strip().lower())
        records[row["roll"]] = {
            "roll": row["roll"], "name": row["name"], "grades": row["grades"],
            "student_id": match["id"] if match else None,
            "matched": bool(match),
        }
        if not match:
            unmatched.append(row["roll"])

    data = {
        "section": section, "exam": exam,
        "subjects": subjects,
        "uploaded_at": datetime.datetime.now().isoformat(timespec="seconds"),
        "uploaded_by": session.get("user", ""),
        "records": records,
        "unmatched_rolls": unmatched,
        "parse_warnings": warnings,
    }
    save_json(endsem_file(section, exam), data)
    background_backup("endsem-upload")
    return jsonify({
        "ok": True, "students_found": len(parsed), "subjects_found": len(subjects),
        "unmatched": len(unmatched), "warnings": warnings[:15],
    })

@app.route("/api/endsem", methods=["DELETE"])
@admin_required
def endsem_delete():
    section = request.args.get("section", "")
    exam    = request.args.get("exam", "")
    key = _key(endsem_file(section, exam))
    if db_exists(key):
        db_delete(key)
        background_backup("endsem-delete")
        return jsonify({"ok": True})
    return jsonify({"error": "Not found."}), 404

def _compute_endsem_analysis(section, exam):
    """Returns (analysis_dict, None) on success, or (None, error_message) if no data."""
    data = load_json(endsem_file(section, exam), None)
    if not data:
        return None, "No result uploaded for this section/exam."
    cfg = get_config()
    subjects = data.get("subjects", [])
    records = data.get("records", {})

    students_out, gpa_rank = [], []
    pass_ct, arrear_ct = 0, 0
    subj_stats = {c: {"appeared": 0, "passed": 0, "point_sum": 0.0} for c in subjects}

    for roll, rec in records.items():
        grades = rec.get("grades", {})
        res = compute_endsem_result(cfg, grades)
        row = {"roll": roll, "name": rec.get("name", ""), "matched": rec.get("matched", False), **res}
        students_out.append(row)
        if res["status"] == "Pass":
            pass_ct += 1
        elif res["arrear_count"]:
            arrear_ct += 1
        if res["gpa"] is not None:
            gpa_rank.append(row)
        for code, g in grades.items():
            if code not in subj_stats:
                continue
            st = subj_stats[code]
            st["appeared"] += 1
            st["point_sum"] += GRADE_POINTS.get(g, 0)
            if g != "U" and g in GRADE_POINTS:
                st["passed"] += 1

    gpa_rank.sort(key=lambda r: r["gpa"], reverse=True)
    for i, r in enumerate(gpa_rank, 1):
        r["rank"] = i
    toppers = gpa_rank[:10]

    subject_summary = []
    for code in subjects:
        st = subj_stats[code]
        appeared = st["appeared"]
        subject_summary.append({
            "code": code,
            "appeared": appeared,
            "passed": st["passed"],
            "failed": appeared - st["passed"],
            "pass_pct": round(st["passed"] / appeared * 100, 1) if appeared else 0.0,
            "avg_grade_point": round(st["point_sum"] / appeared, 2) if appeared else 0.0,
        })
    weakest = sorted([s for s in subject_summary if s["appeared"]], key=lambda s: s["pass_pct"])[:3]

    arrear_list = sorted(
        [s for s in students_out if s["arrear_count"] > 0],
        key=lambda s: s["arrear_count"], reverse=True
    )

    total = len(students_out)
    result = {
        "section": section, "exam": exam,
        "total_students": total,
        "pass_count": pass_ct,
        "arrear_count": arrear_ct,
        "pass_pct": round(pass_ct / total * 100, 1) if total else 0.0,
        "toppers": toppers,
        "subject_summary": subject_summary,
        "weakest_subjects": weakest,
        "arrear_list": arrear_list,
        "unmatched_rolls": data.get("unmatched_rolls", []),
    }
    return result, None

@app.route("/api/endsem/analysis")
@login_required
def endsem_analysis():
    section = request.args.get("section", "")
    exam    = request.args.get("exam", "")
    result, err = _compute_endsem_analysis(section, exam)
    if err:
        return jsonify({"error": err}), 404
    return jsonify(result)

@app.route("/api/endsem/compare")
@login_required
def endsem_compare():
    """Cross-check end-semester results against a CA (internal) exam already in the
    system. Matches subjects by code: only subjects that exist in BOTH the CA subject
    group for this section AND the uploaded end-sem sheet are compared. Flags students
    whose CA result and end-sem result disagree (e.g. passed CA but has an arrear)."""
    section  = request.args.get("section", "")
    exam     = request.args.get("exam", "")
    ca_exam  = request.args.get("ca_exam", "CA3")
    data = load_json(endsem_file(section, exam), None)
    if not data:
        return jsonify({"error": "No end-semester result uploaded for this section/exam."}), 404

    cfg = get_config()
    pass_mark = cfg.get("pass_mark", 50)
    ca_subjects = get_subjects_for_section(section)  # [{code, name}]
    ca_codes = {s["code"] for s in ca_subjects if s.get("code")}
    endsem_codes = set(data.get("subjects", []))
    common_codes = sorted(ca_codes & endsem_codes)
    if not common_codes:
        return jsonify({
            "section": section, "exam": exam, "ca_exam": ca_exam,
            "common_subjects": [], "mismatches": [],
            "note": "No subject codes matched between the CA subject group for this section "
                    "and the codes found in the uploaded end-semester sheet. Comparison needs "
                    "matching subject codes in both places.",
        })

    students = load_json(STUDENTS_FILE, [])
    students_by_id = {s["id"]: s for s in students}
    mismatches = []
    for roll, rec in data["records"].items():
        sid = rec.get("student_id")
        if not sid:
            continue
        end_grades = rec.get("grades", {})
        for code in common_codes:
            end_g = end_grades.get(code)
            if not end_g:
                continue
            end_pass = end_g != "U" and end_g in GRADE_POINTS
            md = _normalize_marks_data(load_json(marks_file(section, ca_exam, code), {}))
            ca_rec = md.get("records", {}).get(sid)
            ca_res = compute_mark_result(ca_rec, pass_mark, md.get("test_max", 100))
            if ca_res["status"] not in ("Pass", "Fail"):
                continue  # no CA data entered / absent — nothing to compare
            ca_pass = ca_res["status"] == "Pass"
            if ca_pass != end_pass:
                mismatches.append({
                    "roll": roll, "name": rec.get("name", ""), "subject": code,
                    "ca_exam": ca_exam, "ca_total": ca_res["total"], "ca_status": ca_res["status"],
                    "endsem_grade": end_g,
                    "endsem_status": "Pass" if end_pass else "Arrear",
                })
    return jsonify({
        "section": section, "exam": exam, "ca_exam": ca_exam,
        "common_subjects": common_codes, "mismatches": mismatches,
    })

def write_endsem_sheet(ws, section, exam, analysis, subjects_meta, records):
    from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
    from openpyxl.utils import get_column_letter
    cfg = get_config()
    thin  = Side(style="thin", color="AAAAAA")
    bdr   = Border(left=thin, right=thin, top=thin, bottom=thin)
    navy_fill = PatternFill("solid", fgColor="16213E")
    good_fill = PatternFill("solid", fgColor="E8F5EE")
    bad_fill  = PatternFill("solid", fgColor="FBEAEC")
    header_font = Font(bold=True, color="FFFFFF", size=10)
    title_font  = Font(bold=True, size=13, color="16213E")
    small_font  = Font(size=9.5, color="6B7280")
    data_font   = Font(size=10)
    good_font   = Font(size=10, color="1E7A52", bold=True)
    bad_font    = Font(size=10, color="B23A48", bold=True)

    ncols = 5 + len(subjects_meta)
    r = 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value=cfg.get("college_name", "HINDUSTHAN INSTITUTE OF TECHNOLOGY").upper())
    c.font = title_font; c.alignment = Alignment(horizontal="center"); r += 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value=f"END SEMESTER RESULT ANALYSIS — {exam}")
    c.font = Font(bold=True, size=11.5, color="16213E"); c.alignment = Alignment(horizontal="center"); r += 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    c = ws.cell(row=r, column=1, value=f"Section: {section}")
    c.font = small_font; c.alignment = Alignment(horizontal="center"); r += 2

    headers = ["S.No", "Register No.", "Name of the Student"] + subjects_meta + ["GPA", "Result"]
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=r, column=col, value=h)
        cell.fill = navy_fill; cell.font = header_font; cell.border = bdr
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    header_row = r; r += 1

    for i, rec in enumerate(sorted(records.values(), key=lambda x: x["roll"]), 1):
        res = rec["result"]
        vals = [i, rec["roll"], rec["name"]]
        for code in subjects_meta:
            vals.append(rec.get("grades", {}).get(code, "—"))
        vals += [res["gpa"] if res["gpa"] is not None else "—", res["status"]]
        is_pass = res["status"] == "Pass"
        for col, v in enumerate(vals, 1):
            cell = ws.cell(row=r, column=col, value=v)
            cell.border = bdr
            cell.alignment = Alignment(horizontal="left" if col == 3 else "center", vertical="center")
            if col == ncols:
                cell.fill = good_fill if is_pass else bad_fill
                cell.font = good_font if is_pass else bad_font
            else:
                cell.font = data_font
        r += 1

    r += 1
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=ncols)
    pc = ws.cell(row=r, column=1,
                 value=f"Strength: {analysis['total_students']}   |   "
                       f"Pass: {analysis['pass_count']}   |   Arrear: {analysis['arrear_count']}   |   "
                       f"Pass %: {analysis['pass_pct']}%")
    pc.font = Font(bold=True, size=11, color="1E7A52" if analysis["pass_pct"] >= 50 else "B23A48")

    widths = [6, 16, 26] + [8] * len(subjects_meta) + [8, 12]
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w
    ws.row_dimensions[header_row].height = 32

@app.route("/api/endsem/export")
@login_required
def endsem_export():
    import openpyxl
    section = request.args.get("section", "")
    exam    = request.args.get("exam", "")
    data = load_json(endsem_file(section, exam), None)
    if not data:
        return jsonify({"error": "No result uploaded for this section/exam."}), 404
    full = _endsem_with_results(data)
    analysis, err = _compute_endsem_analysis(section, exam)
    if err:
        return jsonify({"error": err}), 404

    wb = openpyxl.Workbook(); ws = wb.active; ws.title = "End Sem Analysis"
    write_endsem_sheet(ws, section, exam, analysis, data.get("subjects", []), full["records"])
    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    fname = f"HIT_EndSem_{safe(section)}_{safe(exam)}.xlsx"
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                      as_attachment=True, download_name=fname)

# ══════════════════════════════════════════════════════════════════════════════
# ══════════════════════════════════════════════════════════════════════════════
# STUDENT PROFILE (extended personal database)
# ── One consolidated JSON object keyed by student id, same storage pattern as
# STUDENTS_FILE. This holds admissions/personal details that go beyond the
# roll+name+section already in STUDENTS_FILE — Aadhaar, DOB, contact numbers,
# parent details, address, and a photo. Kept as a SEPARATE record from the core
# student record so the sensitive fields here don't get pulled into attendance/
# marks views that don't need them.
# ══════════════════════════════════════════════════════════════════════════════
PROFILES_FILE = DATA / "student_profiles.json"
PROFILE_FIELDS_FILE = DATA / "student_profile_fields.json"

# Default schema — seeded into Postgres the first time the app runs, then fully
# editable from the Student Profiles page (admin can add/remove/reorder fields
# from here on; this default list is only ever used once, to bootstrap).
# Each field: (key, label, kind, group). "kind" drives light formatting/
# validation only — nothing ever blocks a save. "group" is just how the
# printable biodata report clusters fields into sections.
DEFAULT_PROFILE_FIELDS = [
    ("name_ssc",        "Student Name (as per 10th Mark Sheet, CAPS, initial last)", "caps", "Personal Details"),
    ("name_aadhaar",    "Student Name (as per Aadhaar, CAPS)", "caps", "Personal Details"),
    ("aadhaar_no",      "Student Aadhaar No.", "aadhaar", "Personal Details"),
    ("dob",             "Student Date of Birth", "date", "Personal Details"),
    ("gender",          "Student Gender", "text", "Personal Details"),
    ("blood_group",     "Blood Group", "text", "Personal Details"),
    ("community",       "Student Community", "text", "Personal Details"),
    ("residency",       "Student Dayscholar / Hosteller", "text", "Personal Details"),
    ("admission_quota", "Student Admitted Quota", "text", "Admission Details"),
    ("medium_studied",  "Medium Studied", "text", "Admission Details"),
    ("cutoff_mark",     "Engineering Cutoff Mark", "text", "Admission Details"),
    ("puc_school",      "12th Studied (School)", "text", "Admission Details"),
    ("whatsapp_no",     "Student WhatsApp No.", "mobile", "Contact Details"),
    ("personal_no",     "Student Personal No.", "mobile", "Contact Details"),
    ("personal_email",  "Student Personal Email ID", "email", "Contact Details"),
    ("father_name",     "Father Name", "caps", "Parent / Guardian Details"),
    ("father_mobile",   "Father Mobile No.", "mobile", "Parent / Guardian Details"),
    ("mother_name",     "Mother Name", "caps", "Parent / Guardian Details"),
    ("mother_mobile",   "Mother Mobile No.", "mobile", "Parent / Guardian Details"),
    ("address1",        "Address Line 1 (max 20 char)", "addr20", "Address"),
    ("address2",        "Address Line 2 (max 20 char)", "addr20", "Address"),
    ("address3",        "Address Line 3 (max 20 char)", "addr20", "Address"),
    ("address4",        "Address Line 4 (max 20 char)", "addr20", "Address"),
    ("address5",        "Address Line 5 (max 20 char)", "addr20", "Address"),
]
FIELD_KINDS = {"text", "caps", "date", "email", "mobile", "aadhaar", "addr20"}

def get_profile_fields():
    """Current field schema: list of dicts with key/label/kind/group, in display order.
    Seeded from DEFAULT_PROFILE_FIELDS once, then fully admin-editable from here on."""
    stored = db_get(_key(PROFILE_FIELDS_FILE))  # None only if never set — distinguishes
    if stored is None:                          # that from "admin deleted every field"
        stored = [{"key": k, "label": l, "kind": kd, "group": g} for k, l, kd, g in DEFAULT_PROFILE_FIELDS]
        save_json(PROFILE_FIELDS_FILE, stored)
    return stored

def get_profile_keys():
    return [f["key"] for f in get_profile_fields()]

def slugify_key(label, existing_keys):
    base = re.sub(r"[^a-z0-9]+", "_", label.strip().lower()).strip("_") or "field"
    key = base
    n = 2
    while key in existing_keys:
        key = f"{base}_{n}"
        n += 1
    return key

@app.route("/api/student-profile/fields")
@login_required
def profile_fields_list():
    return jsonify(get_profile_fields())

@app.route("/api/student-profile/fields", methods=["POST"])
@admin_required
def profile_fields_add():
    body = request.get_json(force=True, silent=True) or {}
    label = (body.get("label") or "").strip()
    kind = (body.get("kind") or "text").strip()
    group = (body.get("group") or "Other Details").strip()
    if not label:
        return jsonify({"error": "Field label is required."}), 400
    if kind not in FIELD_KINDS:
        return jsonify({"error": f"Unknown field type '{kind}'. Use one of: {', '.join(sorted(FIELD_KINDS))}"}), 400
    fields = get_profile_fields()
    existing_keys = {f["key"] for f in fields}
    key = slugify_key(label, existing_keys)
    fields.append({"key": key, "label": label, "kind": kind, "group": group})
    save_json(PROFILE_FIELDS_FILE, fields)
    background_backup("profile-field-added")
    return jsonify({"ok": True, "field": fields[-1]})

@app.route("/api/student-profile/fields/<key>", methods=["DELETE"])
@admin_required
def profile_fields_delete(key):
    fields = get_profile_fields()
    remaining = [f for f in fields if f["key"] != key]
    if len(remaining) == len(fields):
        return jsonify({"error": f"Field '{key}' not found."}), 404
    save_json(PROFILE_FIELDS_FILE, remaining)
    background_backup("profile-field-deleted")
    return jsonify({"ok": True,
                     "note": "The field is removed from the form, template and reports. "
                              "Any values already saved under that field are left in the "
                              "database untouched (harmless, just no longer shown)."})

@app.route("/api/student-profile/fields/<key>/move", methods=["POST"])
@admin_required
def profile_fields_move(key):
    """direction: 'up' or 'down' — reorder one step, for controlling field/report order."""
    direction = (request.get_json(force=True, silent=True) or {}).get("direction", "")
    fields = get_profile_fields()
    idx = next((i for i, f in enumerate(fields) if f["key"] == key), None)
    if idx is None:
        return jsonify({"error": f"Field '{key}' not found."}), 404
    swap_with = idx - 1 if direction == "up" else idx + 1 if direction == "down" else None
    if swap_with is None or not (0 <= swap_with < len(fields)):
        return jsonify({"error": "Nothing to move."}), 400
    fields[idx], fields[swap_with] = fields[swap_with], fields[idx]
    save_json(PROFILE_FIELDS_FILE, fields)
    return jsonify({"ok": True})

@app.route("/api/student-profile/cleanup-dates", methods=["POST"])
@admin_required
def profile_cleanup_dates():
    """One-time fix for profiles saved before the DOB-time-component bug was fixed —
    re-runs every 'date'-kind field through normalize_profile's date cleanup and
    re-saves. Safe to run repeatedly; only touches values that actually had a
    lingering time component."""
    fields = get_profile_fields()
    date_keys = [f["key"] for f in fields if f["kind"] == "date"]
    profiles = load_json(PROFILES_FILE, {})
    fixed = 0
    time_pattern = re.compile(r"^(\d{4}-\d{2}-\d{2})[ T]\d{2}:\d{2}:\d{2}.*$")
    for sid, prof in profiles.items():
        changed = False
        for key in date_keys:
            v = prof.get(key, "")
            if isinstance(v, str):
                m = time_pattern.match(v)
                if m:
                    prof[key] = m.group(1)
                    changed = True
        if changed:
            fixed += 1
    if fixed:
        save_json(PROFILES_FILE, profiles)
        background_backup("profile-dates-cleanup")
    return jsonify({"ok": True, "profiles_fixed": fixed})

def normalize_profile(raw):
    """Clean/lightly-validate one profile's field values. Never blocks a save —
    returns (clean_dict, warnings[]) so obviously-off data still gets stored and
    flagged, rather than silently rejected (real admissions data is messy)."""

    clean, warnings = {}, []
    for f in get_profile_fields():
        key, label, kind = f["key"], f["label"], f["kind"]
        v_raw = raw.get(key, "")
        if isinstance(v_raw, (datetime.datetime, datetime.date)):
            # Excel bulk-import gives back a real datetime object for date-formatted
            # cells — format as date-only immediately, before it becomes "... 00:00:00".
            v = v_raw.strftime("%Y-%m-%d")
        else:
            v = "" if v_raw is None else str(v_raw).strip()
            if kind == "date":
                # strip any lingering time component from other sources (e.g. "2007-05-14 00:00:00")
                v = re.sub(r"^(\d{4}-\d{2}-\d{2})[ T]\d{2}:\d{2}:\d{2}.*$", r"\1", v)
        if kind == "caps":
            v = v.upper()
        elif kind == "addr20":
            if len(v) > 20:
                warnings.append(f"{label} was longer than 20 characters — truncated.")
                v = v[:20]
        elif kind == "aadhaar" and v:
            digits = re.sub(r"\D", "", v)
            if len(digits) != 12:
                warnings.append(f"{label} '{v}' doesn't look like a 12-digit Aadhaar number — saved as entered.")
            else:
                v = digits
        elif kind == "mobile" and v:
            digits = re.sub(r"\D", "", v)
            if len(digits) == 12 and digits.startswith("91"):
                digits = digits[2:]
            if len(digits) != 10:
                warnings.append(f"{label} '{v}' doesn't look like a 10-digit mobile number — saved as entered.")
            else:
                v = digits
        elif kind == "email" and v:
            if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", v):
                warnings.append(f"{label} '{v}' doesn't look like a valid email — saved as entered.")
        clean[key] = v
    return clean, warnings

def get_profile(sid):
    return load_json(PROFILES_FILE, {}).get(sid, {})

def profile_completeness(profile, has_photo=False):
    """Photo counts as one of the required items — a profile isn't complete without it."""
    keys = get_profile_keys()
    filled = sum(1 for k in keys if profile.get(k))
    if has_photo:
        filled += 1
    return round(filled / (len(keys) + 1) * 100)

def _has_photo(sid):
    return len(blob_list(f"student_photos/{sid}.")) > 0

@app.route("/api/student-profile/list")
@login_required
def profile_list():
    section = request.args.get("section", "")
    students = load_json(STUDENTS_FILE, [])
    if section:
        students = [s for s in students if s["section"] == section]
    profiles = load_json(PROFILES_FILE, {})
    out = []
    for s in sorted(students, key=lambda s: s["roll"]):
        prof = profiles.get(s["id"], {})
        has_photo = _has_photo(s["id"])
        out.append({
            "id": s["id"], "roll": s["roll"], "name": s["name"], "section": s["section"],
            "completeness": profile_completeness(prof, has_photo),
            "has_photo": has_photo,
        })
    return jsonify(out)

@app.route("/api/student-profile/<sid>")
@login_required
def profile_get(sid):
    students = load_json(STUDENTS_FILE, [])
    student = next((s for s in students if s["id"] == sid), None)
    if not student:
        return jsonify({"error": "Student not found."}), 404
    has_photo = _has_photo(sid)
    return jsonify({
        "id": student["id"], "roll": student["roll"], "name": student["name"], "section": student["section"],
        "profile": get_profile(sid),
        "has_photo": has_photo,
        "completeness": profile_completeness(get_profile(sid), has_photo),
    })

@app.route("/api/student-profile/<sid>", methods=["POST"])
@admin_required
def profile_save(sid):
    students = load_json(STUDENTS_FILE, [])
    if not any(s["id"] == sid for s in students):
        return jsonify({"error": "Student not found."}), 404
    body = request.get_json(force=True, silent=True) or {}
    clean, warnings = normalize_profile(body)
    profiles = load_json(PROFILES_FILE, {})
    clean["updated_at"] = datetime.datetime.now().isoformat(timespec="seconds")
    clean["updated_by"] = session.get("user", "")
    profiles[sid] = clean
    save_json(PROFILES_FILE, profiles)
    has_photo = _has_photo(sid)
    if not has_photo:
        warnings.append("No photo uploaded yet for this student — required for a complete profile.")
    background_backup("student-profile-save")
    return jsonify({"ok": True, "warnings": warnings, "completeness": profile_completeness(clean, has_photo)})

@app.route("/api/student-profile/<sid>/photo", methods=["POST"])
@admin_required
def profile_photo_upload(sid):
    students = load_json(STUDENTS_FILE, [])
    if not any(s["id"] == sid for s in students):
        return jsonify({"error": "Student not found."}), 404
    if "file" not in request.files:
        return jsonify({"error": "No file uploaded"}), 400
    f = request.files["file"]
    ext = f.filename.rsplit(".", 1)[-1].lower() if "." in f.filename else ""
    if ext not in ALLOWED_LOGO_EXT:
        return jsonify({"error": f"Unsupported file type: {ext}"}), 400
    blob_delete_prefix(f"student_photos/{sid}.")
    blob_set(f"student_photos/{sid}.{ext}", f.read(), LOGO_MIME.get(ext, "application/octet-stream"))
    background_backup("student-photo-uploaded")
    return jsonify({"ok": True, "url": f"/api/student-profile/{sid}/photo"})

@app.route("/api/student-profile/<sid>/photo")
@login_required
def profile_photo_serve(sid):
    keys = blob_list(f"student_photos/{sid}.")
    if not keys:
        return jsonify({"error": "No photo uploaded."}), 404
    content, content_type = blob_get(keys[0])
    return Response(content, mimetype=content_type)

@app.route("/api/student-profile/<sid>/photo", methods=["DELETE"])
@admin_required
def profile_photo_delete(sid):
    blob_delete_prefix(f"student_photos/{sid}.")
    background_backup("student-photo-removed")
    return jsonify({"ok": True})

@app.route("/api/student-profile/template")
@admin_required
def profile_template():
    import openpyxl
    from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
    wb = openpyxl.Workbook(); ws = wb.active; ws.title = "Student Profiles"
    thin  = Side(style="thin", color="AAAAAA")
    bdr   = Border(left=thin, right=thin, top=thin, bottom=thin)
    hfill = PatternFill("solid", fgColor="16213E")
    hfont = Font(bold=True, color="FFFFFF", name="Calibri", size=10)
    dfont = Font(name="Calibri", size=10)
    headers = ["Register Number", "Section"] + [f["label"] for f in get_profile_fields()]
    for col, h in enumerate(headers, 1):
        c = ws.cell(row=1, column=col, value=h)
        c.fill = hfill; c.font = hfont; c.border = bdr
        c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    # pre-fill register number + section for every existing student, so the office
    # just fills in the rest of the columns and re-uploads
    for i, s in enumerate(sorted(load_json(STUDENTS_FILE, []), key=lambda s: (s["section"], s["roll"])), 2):
        ws.cell(row=i, column=1, value=s["roll"]).font = dfont
        ws.cell(row=i, column=2, value=s["section"]).font = dfont
        for col in range(1, len(headers) + 1):
            ws.cell(row=i, column=col).border = bdr
    ws.column_dimensions["A"].width = 16
    ws.column_dimensions["B"].width = 12
    for col in range(3, len(headers) + 1):
        ws.column_dimensions[chr(64 + col) if col <= 26 else "A" + chr(64 + col - 26)].width = 18
    ws.row_dimensions[1].height = 42
    ws.freeze_panes = "C2"
    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                      as_attachment=True, download_name="HIT_Student_Profile_Template.xlsx")

@app.route("/api/student-profile/import", methods=["POST"])
@admin_required
def profile_import():
    import openpyxl
    if "file" not in request.files:
        return jsonify({"error": "No file uploaded"}), 400
    try:
        wb = openpyxl.load_workbook(request.files["file"], data_only=True)
        ws = wb.active
    except Exception as e:
        return jsonify({"error": str(e)}), 400

    students = load_json(STUDENTS_FILE, [])
    by_roll_section = {(s["roll"].strip().lower(), s["section"].lower()): s for s in students}
    profiles = load_json(PROFILES_FILE, {})

    updated, skipped, errors, all_warnings = 0, 0, [], []
    rows = list(ws.iter_rows(values_only=True))
    if not rows:
        return jsonify({"error": "Sheet is empty."}), 400
    header = [str(h or "").strip() for h in rows[0]]
    for row in rows[1:]:
        if not any(row):
            continue
        row = list(row) + [None] * (len(header) - len(row))
        roll = str(row[0] or "").strip()
        section = str(row[1] or "").strip()
        if not roll or not section:
            skipped += 1
            continue
        match = by_roll_section.get((roll.lower(), section.lower()))
        if not match:
            skipped += 1
            errors.append(f"No student found for register no. '{roll}' in section '{section}'.")
            continue
        raw = {}
        for i, f in enumerate(get_profile_fields(), 2):
            raw[f["key"]] = row[i] if i < len(row) else ""
        clean, warnings = normalize_profile(raw)
        clean["updated_at"] = datetime.datetime.now().isoformat(timespec="seconds")
        clean["updated_by"] = session.get("user", "")
        profiles[match["id"]] = clean
        updated += 1
        all_warnings.extend(f"{roll}: {w}" for w in warnings)

    save_json(PROFILES_FILE, profiles)
    if updated > 0:
        background_backup("student-profile-import")
    return jsonify({"updated": updated, "skipped": skipped, "errors": errors[:15], "warnings": all_warnings[:20]})

@app.route("/api/student-profile/export")
@admin_required
def profile_export():
    import openpyxl
    from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
    section = request.args.get("section", "")
    students = load_json(STUDENTS_FILE, [])
    if section:
        students = [s for s in students if s["section"] == section]
    profiles = load_json(PROFILES_FILE, {})

    wb = openpyxl.Workbook(); ws = wb.active; ws.title = "Student Profiles"
    thin  = Side(style="thin", color="AAAAAA")
    bdr   = Border(left=thin, right=thin, top=thin, bottom=thin)
    hfill = PatternFill("solid", fgColor="16213E")
    hfont = Font(bold=True, color="FFFFFF", name="Calibri", size=10)
    dfont = Font(name="Calibri", size=10)
    keys = get_profile_keys()
    headers = ["Register Number", "Name", "Section"] + [f["label"] for f in get_profile_fields()]
    for col, h in enumerate(headers, 1):
        c = ws.cell(row=1, column=col, value=h)
        c.fill = hfill; c.font = hfont; c.border = bdr
        c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    for i, s in enumerate(sorted(students, key=lambda s: (s["section"], s["roll"])), 2):
        prof = profiles.get(s["id"], {})
        vals = [s["roll"], s["name"], s["section"]] + [prof.get(k, "") for k in keys]
        for col, v in enumerate(vals, 1):
            c = ws.cell(row=i, column=col, value=v)
            c.font = dfont; c.border = bdr
            c.alignment = Alignment(horizontal="left" if col in (1, 2) else "center", vertical="center")
    ws.column_dimensions["A"].width = 16
    ws.column_dimensions["B"].width = 24
    ws.column_dimensions["C"].width = 12
    ws.freeze_panes = "D2"
    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    fname = f"HIT_Student_Profiles_{safe(section) if section else 'ALL'}.xlsx"
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                      as_attachment=True, download_name=fname)

# ══════════════════════════════════════════════════════════════════════════════
# ══════════════════════════════════════════════════════════════════════════════
# STUDENT PROFILE REPORT (printable one-page biodata)
# ── A completely separate module from the existing attendance/marks Reports —
# nothing here touches that code. Given a register number, returns everything
# needed to render one printable biodata page: student info, the full profile,
# and the photo, plus the college's letterhead config (name/logos) so the
# printed page matches your other reports without duplicating that setup.
# ══════════════════════════════════════════════════════════════════════════════
@app.route("/api/student-profile/find")
@login_required
def profile_find():
    """Look up a student by register number alone (no section needed) — the
    entry point for 'type a register number, get their biodata'."""
    roll = request.args.get("roll", "").strip()
    if not roll:
        return jsonify({"error": "Enter a register number."}), 400
    students = load_json(STUDENTS_FILE, [])
    match = next((s for s in students if s["roll"].strip().lower() == roll.lower()), None)
    if not match:
        return jsonify({"error": f"No student found with register number '{roll}'."}), 404
    return jsonify({"id": match["id"], "roll": match["roll"], "name": match["name"], "section": match["section"]})

@app.route("/api/student-profile/biodata")
@login_required
def profile_biodata():
    """Everything needed for the one-page printable biodata report, by register number.
    Optionally includes an attendance summary for a date range (reuses the existing
    compute_student_report() used by Reports — read-only, nothing there is modified)."""
    roll = request.args.get("roll", "").strip()
    if not roll:
        return jsonify({"error": "Enter a register number."}), 400
    students = load_json(STUDENTS_FILE, [])
    match = next((s for s in students if s["roll"].strip().lower() == roll.lower()), None)
    if not match:
        return jsonify({"error": f"No student found with register number '{roll}'."}), 404
    cfg = get_config()
    profile = get_profile(match["id"])
    has_photo = _has_photo(match["id"])

    to_dt = request.args.get("to", "").strip() or today()
    from_dt = request.args.get("from", "").strip()
    if not from_dt:
        from_dt = (datetime.date.fromisoformat(to_dt) - datetime.timedelta(days=180)).isoformat()

    attendance = None
    rpt = compute_student_report(match["id"], from_dt, to_dt)
    if rpt:
        attendance = {
            "from": rpt["from"], "to": rpt["to"],
            "working_days": rpt["working_days"],
            "days_present": rpt["days_present"], "days_total": rpt["days_total"],
            "day_pct": rpt["day_pct"],
        }

    return jsonify({
        "id": match["id"], "roll": match["roll"], "name": match["name"], "section": match["section"],
        "profile": profile,
        "fields": get_profile_fields(),
        "has_photo": has_photo,
        "completeness": profile_completeness(profile, has_photo),
        "photo_url": f"/api/student-profile/{match['id']}/photo" if has_photo else "",
        "college_name": cfg.get("college_name", "HINDUSTHAN INSTITUTE OF TECHNOLOGY"),
        "logo_left_url": cfg.get("logo_left_url", ""),
        "logo_right_url": cfg.get("logo_right_url", ""),
        "academic_year": cfg.get("academic_year", ""),
        "attendance": attendance,
    })

@app.route("/api/student-profile/biodata/bulk-pdf")
@admin_required
def profile_biodata_bulk_pdf():
    """One combined PDF — every student in a section (or a whole branch) laid
    out exactly like the single-student biodata report, one A4 page each,
    ready to print or archive. Reflects whatever fields are currently
    configured in Manage Fields, and whatever data is filled in."""
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.units import mm
    from reportlab.lib import colors
    from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer, Image as RLImage, PageBreak
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.lib.enums import TA_CENTER

    section = request.args.get("section", "").strip()
    branch = request.args.get("branch", "").strip()
    if not section and not branch:
        return jsonify({"error": "Provide a section or a branch."}), 400

    students = load_json(STUDENTS_FILE, [])
    if section:
        students = [s for s in students if s["section"] == section]
        scope_label = section
    else:
        students = [s for s in students if section_branch(s["section"]) == branch]
        scope_label = branch
    if not students:
        return jsonify({"error": f"No students found for '{scope_label}'."}), 404
    students.sort(key=lambda s: (s["section"], s["roll"]))

    cfg = get_config()
    fields = get_profile_fields()
    profiles = load_json(PROFILES_FILE, {})

    to_dt = request.args.get("to", "").strip() or today()
    from_dt = request.args.get("from", "").strip()
    if not from_dt:
        from_dt = (datetime.date.fromisoformat(to_dt) - datetime.timedelta(days=180)).isoformat()

    NAVY = colors.HexColor("#16213E")
    GOLD = colors.HexColor("#C9A24B")
    GREY = colors.HexColor("#6B7280")
    BORDER = colors.HexColor("#E3E1DA")

    # Page geometry: generous left margin for binding/punch holes, larger fonts
    # throughout so the page reads comfortably rather than looking crammed in.
    LEFT_MARGIN = 26 * mm    # binding side
    RIGHT_MARGIN = 14 * mm
    TOP_MARGIN = 16 * mm
    BOTTOM_MARGIN = 16 * mm
    CONTENT_WIDTH = A4[0] - LEFT_MARGIN - RIGHT_MARGIN  # ~170mm

    styles = getSampleStyleSheet()
    college_style = ParagraphStyle("college", parent=styles["Normal"], fontName="Helvetica-Bold", fontSize=16, textColor=NAVY, alignment=TA_CENTER, leading=19)
    sub_style = ParagraphStyle("sub", parent=styles["Normal"], fontSize=10, textColor=GREY, alignment=TA_CENTER, leading=12)
    doctitle_style = ParagraphStyle("doctitle", parent=styles["Normal"], fontName="Helvetica-Bold", fontSize=11, textColor=GOLD, alignment=TA_CENTER, spaceBefore=3, leading=13)
    name_style = ParagraphStyle("name", parent=styles["Normal"], fontName="Helvetica-Bold", fontSize=19, textColor=NAVY, leading=22)
    roll_style = ParagraphStyle("roll", parent=styles["Normal"], fontSize=12.5, textColor=GREY, spaceBefore=3, leading=15)
    tag_style = ParagraphStyle("tag", parent=styles["Normal"], fontSize=11, textColor=NAVY, spaceBefore=6, leading=13)
    group_h_style = ParagraphStyle("grouph", parent=styles["Normal"], fontName="Helvetica-Bold", fontSize=11, textColor=GOLD, spaceBefore=8, spaceAfter=3)
    label_style = ParagraphStyle("label", parent=styles["Normal"], fontSize=10, textColor=GREY, leading=12)
    val_style = ParagraphStyle("val", parent=styles["Normal"], fontSize=10, textColor=colors.HexColor("#1B2233"), fontName="Helvetica-Bold", leading=12)
    empty_style = ParagraphStyle("empty", parent=val_style, textColor=colors.HexColor("#C7C4BB"), fontName="Helvetica-Oblique")
    addr_style = ParagraphStyle("addr", parent=styles["Normal"], fontSize=10.5, textColor=colors.HexColor("#1B2233"), leading=15)
    foot_style = ParagraphStyle("foot", parent=styles["Normal"], fontSize=9, textColor=GREY)

    logo_left_bytes = logo_right_bytes = None
    ll = blob_list("logos/logo_left.")
    if ll:
        logo_left_bytes, _ = blob_get(ll[0])
    lr = blob_list("logos/logo_right.")
    if lr:
        logo_right_bytes, _ = blob_get(lr[0])

    def val_paragraph(v):
        return Paragraph(v, val_style) if v else Paragraph("Not provided", empty_style)

    story = []
    for idx, s in enumerate(students):
        prof = profiles.get(s["id"], {})
        has_photo = _has_photo(s["id"])

        # ── letterhead ──
        logo_l = RLImage(io.BytesIO(logo_left_bytes), width=15 * mm, height=15 * mm) if logo_left_bytes else Paragraph("", sub_style)
        logo_r = RLImage(io.BytesIO(logo_right_bytes), width=15 * mm, height=15 * mm) if logo_right_bytes else Paragraph("", sub_style)
        title_block = [Paragraph(cfg.get("college_name", "HINDUSTHAN INSTITUTE OF TECHNOLOGY").upper(), college_style),
                        Paragraph("Coimbatore", sub_style),
                        Paragraph("STUDENT BIODATA", doctitle_style)]
        head_table = Table([[logo_l, title_block, logo_r]], colWidths=[20 * mm, CONTENT_WIDTH - 40 * mm, 20 * mm])
        head_table.setStyle(TableStyle([
            ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
            ("LINEBELOW", (0, 0), (-1, 0), 2, NAVY),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
        ]))
        story.append(head_table)
        story.append(Spacer(1, 6))

        # ── name/roll/section on the left, photo top-right ──
        name_val = find_profile_value(prof, ID_CARD_FIELD_CANDIDATES["name"]) or s["name"]
        id_block = [Paragraph(name_val, name_style),
                    Paragraph(f"Register No: {s['roll']}", roll_style),
                    Paragraph(f"{s['section']}", tag_style)]
        if has_photo:
            pk = blob_list(f"student_photos/{s['id']}.")
            content, _ = blob_get(pk[0])
            photo_flowable = RLImage(io.BytesIO(content), width=28 * mm, height=35 * mm)
        else:
            photo_flowable = Paragraph("No Photo", sub_style)
        top_table = Table([[id_block, photo_flowable]], colWidths=[CONTENT_WIDTH - 30 * mm, 30 * mm])
        top_table.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "TOP")]))
        story.append(top_table)
        story.append(Spacer(1, 8))

        # ── dynamic grouped fields (mirrors the on-screen report's grouping) ──
        groups_order, by_group = [], {}
        for f in fields:
            g = f.get("group") or "Other Details"
            if g not in by_group:
                by_group[g] = []
                groups_order.append(g)
            by_group[g].append(f)

        for g in groups_order:
            gfields = by_group[g]
            addr_fields = [f for f in gfields if f["kind"] == "addr20"]
            other_fields = [f for f in gfields if f["kind"] != "addr20"]
            story.append(Paragraph(g.upper(), group_h_style))
            if other_fields:
                rows = []
                for i in range(0, len(other_fields), 2):
                    pair = other_fields[i:i + 2]
                    row = []
                    for f in pair:
                        row.append(Paragraph(f["label"], label_style))
                        row.append(val_paragraph(prof.get(f["key"], "")))
                    if len(pair) == 1:
                        row += [Paragraph("", label_style), Paragraph("", val_style)]
                    rows.append(row)
                col_label_w = CONTENT_WIDTH * 0.20
                col_val_w = CONTENT_WIDTH * 0.30
                t = Table(rows, colWidths=[col_label_w, col_val_w, col_label_w, col_val_w])
                t.setStyle(TableStyle([
                    ("VALIGN", (0, 0), (-1, -1), "TOP"),
                    ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
                    ("TOPPADDING", (0, 0), (-1, -1), 3),
                    ("LINEBELOW", (0, 0), (-1, -1), 0.4, BORDER),
                ]))
                story.append(t)
            if addr_fields:
                lines = [prof.get(f["key"]) for f in addr_fields if prof.get(f["key"])]
                story.append(Paragraph(", ".join(lines) if lines else "Not provided", addr_style if lines else empty_style))
            story.append(Spacer(1, 1))

        # ── attendance summary — deliberately near the bottom, after everything else ──
        rpt = compute_student_report(s["id"], from_dt, to_dt)
        story.append(Paragraph("ATTENDANCE SUMMARY", group_h_style))
        if rpt and rpt.get("working_days"):
            pct = rpt["day_pct"] or 0
            pct_color = "#1E7A52" if pct >= 75 else "#B23A48"
            att_row = [[
                Paragraph(f"<b>{rpt['days_total']}</b><br/><font size=8 color='#6B7280'>TOTAL DAYS</font>", val_style),
                Paragraph(f"<b>{rpt['days_present']}</b><br/><font size=8 color='#6B7280'>PRESENT</font>", val_style),
                Paragraph(f"<b><font color='{pct_color}'>{rpt['day_pct']}%</font></b><br/><font size=8 color='#6B7280'>ATTENDANCE</font>", val_style),
                Paragraph(f"<b>{rpt['from']} to {rpt['to']}</b><br/><font size=8 color='#6B7280'>AS ON DATE</font>", val_style),
            ]]
            col_a = CONTENT_WIDTH * 0.18
            col_b = CONTENT_WIDTH * (1 - 0.18 * 3)
            att_table = Table(att_row, colWidths=[col_a, col_a, col_a, col_b])
            att_table.setStyle(TableStyle([
                ("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#F4F3EF")),
                ("ALIGN", (0, 0), (-1, -1), "CENTER"),
                ("TOPPADDING", (0, 0), (-1, -1), 6), ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
            ]))
            story.append(att_table)
        else:
            story.append(Paragraph("No attendance recorded for this period.", empty_style))

        # ── footer ──
        story.append(Spacer(1, 10))
        gen_date = datetime.datetime.now().strftime("%d %b %Y")
        foot_table = Table([[Paragraph(f"Generated: {gen_date}", foot_style),
                              Paragraph("Signature of Student / Parent", foot_style)]], colWidths=[CONTENT_WIDTH / 2, CONTENT_WIDTH / 2])
        foot_table.setStyle(TableStyle([("LINEABOVE", (0, 0), (-1, 0), 0.6, BORDER), ("TOPPADDING", (0, 0), (-1, -1), 6)]))
        story.append(foot_table)

        if idx < len(students) - 1:
            story.append(PageBreak())

    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, topMargin=TOP_MARGIN, bottomMargin=BOTTOM_MARGIN,
                             leftMargin=LEFT_MARGIN, rightMargin=RIGHT_MARGIN)
    doc.build(story)
    buf.seek(0)
    fname = f"HIT_Biodata_Bulk_{safe(scope_label)}.pdf"
    return send_file(buf, mimetype="application/pdf", as_attachment=True, download_name=fname)

# ══════════════════════════════════════════════════════════════════════════════
# ID CARD EXPORT (branch-wise, from Student Profiles)
# ── Pulls only from Student Profile data (never touches Reports/attendance
# code). Groups sections into "branches" by stripping the trailing -A/-B/-C
# suffix (e.g. CSE-A, CSE-B, CSE-C all belong to branch "CSE"). Output matches
# the college's ID card vendor template exactly: a spreadsheet with these exact
# column headers, plus each student's photo as a SEPARATE file named after
# their register number (per the vendor's "PHOTO(Rollnumber.jpg)" column,
# photos are referenced by filename, not embedded in the sheet) — so the
# export is a ZIP containing the spreadsheet + a photos/ folder.
# ══════════════════════════════════════════════════════════════════════════════
ID_CARD_FIELD_CANDIDATES = {
    "name":     ["name_aadhaar", "name_ssc"],           # prefer Aadhaar-matching name for official ID
    "dob":      ["dob"],
    "blood":    ["blood_group"],
    "mobile":   ["personal_no", "whatsapp_no"],
    "residency": ["residency"],
}
# Exact header text required by the vendor template — copied character-for-character
# (including inconsistent spacing/punctuation in their original file) since their
# import process may match on exact header text.
ID_CARD_HEADERS = [
    "S.NO",
    "ADDRESS LINE 1 (MAXIMUM 25 CHAR)",
    "ADDRESS LINE 2(MAXIMUM 25 CHAR)",
    "ADDRESS LINE 3 (MAXIMUM 25 CHAR)",
    "ADDRESS LINE 4 (MAXIMUM 25 CHAR)",
    "PHONE NO",
    "DOB(DD-MM-YYYY)  Use only - (Hyphen.)",
    "BLOOD GROUP",
    "VALID(BATCH)",
    "ROLL NUMBER  ",
    "NAME",
    "PHOTO(Rollnumber.jpg)",
    "DEPARTMENT (Don\u2019t use Section/Batch)",
    "day scholar/ hosteler/ bus",
]

def section_branch(section):
    """CSE-A / CSE-B / CSE-C -> 'CSE'. Sections with no '-' (e.g. AERO) are their own branch."""
    return section.rsplit("-", 1)[0] if "-" in section else section

def get_branches():
    return sorted(set(section_branch(s) for s in get_sections()))

def find_profile_value(profile, candidate_keys):
    for k in candidate_keys:
        v = profile.get(k)
        if v:
            return v
    return ""

def profile_address_lines(profile, fields, n=4):
    """Up to n address lines, in field order, already ≤20 chars each from how
    address fields are normalized on save — comfortably within the vendor's 25-char limit."""
    addr_keys = [f["key"] for f in fields if f["kind"] == "addr20"]
    lines = [profile.get(k, "") for k in addr_keys]
    lines = (lines + [""] * n)[:n]
    return lines

def format_dob_ddmmyyyy(raw):
    """Best-effort reformat to the vendor's required DD-MM-YYYY. Passes through
    unrecognised formats unchanged rather than blanking real data."""
    raw = (raw or "").strip()
    if not raw:
        return ""
    raw = re.sub(r"[ T]\d{2}:\d{2}:\d{2}(\.\d+)?$", "", raw)  # strip a trailing time component, if any
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})$", raw)          # YYYY-MM-DD
    if m:
        return f"{m.group(3)}-{m.group(2)}-{m.group(1)}"
    if re.match(r"^\d{2}-\d{2}-\d{4}$", raw):                # already DD-MM-YYYY
        return raw
    m = re.match(r"^(\d{1,2})/(\d{1,2})/(\d{4})$", raw)      # DD/MM/YYYY
    if m:
        return f"{int(m.group(1)):02d}-{int(m.group(2)):02d}-{m.group(3)}"
    return raw

def derive_batch(roll, course_years=4):
    """Best-effort admission-year batch string (e.g. '2024-2028'), derived from the
    2-digit year embedded in this college's register-number pattern (characters 5-6,
    e.g. 720824105501 -> '24' -> 2024). Auto-derived — worth a quick visual check on
    the exported sheet, since this is inferred from the roll number, not stored data."""
    digits = re.sub(r"\D", "", roll or "")
    if len(digits) < 6:
        return ""
    yy = digits[4:6]
    if not yy.isdigit():
        return ""
    year = 2000 + int(yy)
    return f"{year}-{year + course_years}"

@app.route("/api/id-card/branches")
@admin_required
def id_card_branches():
    branches = get_branches()
    students = load_json(STUDENTS_FILE, [])
    counts = {}
    for s in students:
        b = section_branch(s["section"])
        counts[b] = counts.get(b, 0) + 1
    return jsonify([{"branch": b, "student_count": counts.get(b, 0)} for b in branches])

@app.route("/api/id-card/export")
@admin_required
def id_card_export():
    import openpyxl
    from openpyxl.styles import Font, Alignment, PatternFill, Border, Side
    from openpyxl.utils import get_column_letter

    branch = request.args.get("branch", "").strip()
    if not branch:
        return jsonify({"error": "branch is required."}), 400

    students = [s for s in load_json(STUDENTS_FILE, []) if section_branch(s["section"]) == branch]
    if not students:
        return jsonify({"error": f"No students found for branch '{branch}'."}), 404
    students.sort(key=lambda s: (s["section"], s["roll"]))

    fields = get_profile_fields()
    profiles = load_json(PROFILES_FILE, {})

    wb = openpyxl.Workbook(); ws = wb.active; ws.title = "Sheet1"
    thin  = Side(style="thin", color="AAAAAA")
    bdr   = Border(left=thin, right=thin, top=thin, bottom=thin)
    hfill = PatternFill("solid", fgColor="16213E")
    hfont = Font(bold=True, color="FFFFFF", size=10)
    dfont = Font(size=10)

    for col, h in enumerate(ID_CARD_HEADERS, 1):
        c = ws.cell(row=1, column=col, value=h)
        c.fill = hfill; c.font = hfont; c.border = bdr
        c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)

    missing_photos = []
    photo_files = {}  # roll -> (bytes, ext) to zip up alongside the sheet
    for i, s in enumerate(students, 2):
        prof = profiles.get(s["id"], {})
        addr1, addr2, addr3, addr4 = profile_address_lines(prof, fields)
        roll = s["roll"]

        photo_keys = blob_list(f"student_photos/{s['id']}.")
        if photo_keys:
            content, _ctype = blob_get(photo_keys[0])
            ext = photo_keys[0].rsplit(".", 1)[-1].lower()
            photo_files[roll] = (content, ext)
            photo_cell = f"{roll}.{ext}"
        else:
            missing_photos.append(roll)
            photo_cell = ""

        vals = [
            i - 1,                                                                 # S.NO
            addr1, addr2, addr3, addr4,                                            # ADDRESS 1-4
            find_profile_value(prof, ID_CARD_FIELD_CANDIDATES["mobile"]),           # PHONE NO
            format_dob_ddmmyyyy(find_profile_value(prof, ID_CARD_FIELD_CANDIDATES["dob"])),  # DOB
            find_profile_value(prof, ID_CARD_FIELD_CANDIDATES["blood"]),            # BLOOD GROUP
            derive_batch(roll),                                                    # VALID(BATCH)
            roll,                                                                  # ROLL NUMBER
            find_profile_value(prof, ID_CARD_FIELD_CANDIDATES["name"]) or s["name"],# NAME
            photo_cell,                                                            # PHOTO(Rollnumber.jpg)
            f"B.E/B.TECH - {branch}",                                              # DEPARTMENT
            find_profile_value(prof, ID_CARD_FIELD_CANDIDATES["residency"]),        # day scholar/hosteler/bus
        ]
        for col, v in enumerate(vals, 1):
            c = ws.cell(row=i, column=col, value=v)
            c.border = bdr; c.font = dfont
            c.alignment = Alignment(horizontal="left" if col in (2, 3, 4, 5, 11) else "center", vertical="center")

    widths = [6, 16, 16, 16, 16, 12, 15, 10, 12, 14, 22, 18, 18, 16]
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w
    ws.row_dimensions[1].height = 30
    ws.freeze_panes = "A2"

    xlsx_buf = io.BytesIO(); wb.save(xlsx_buf); xlsx_buf.seek(0)

    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{branch}_ID_Card_Data.xlsx", xlsx_buf.read())
        for roll, (content, ext) in photo_files.items():
            zf.writestr(f"photos/{roll}.{ext}", content)
        if missing_photos:
            note = (f"{len(missing_photos)} student(s) have no photo uploaded in Student Profiles "
                     "yet, so they're missing from the photos/ folder and the PHOTO column is blank "
                     "for them. Upload their photos and re-export before sending to the vendor.\n\n"
                     + "\n".join(missing_photos))
            zf.writestr("MISSING_PHOTOS.txt", note)
        zf.writestr("NOTE.txt",
            "VALID(BATCH) is auto-derived from each register number's embedded admission year "
            "(assumes a 4-year B.E/B.TECH course) — worth a quick check on the sheet before sending "
            "to the vendor, in case any student's roll number doesn't follow the usual pattern.")
    zip_buf.seek(0)

    fname = f"HIT_ID_Card_{safe(branch)}.zip"
    return send_file(zip_buf, mimetype="application/zip", as_attachment=True, download_name=fname)

# ══════════════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    debug_mode = os.environ.get("FLASK_DEBUG", "0") == "1"
    print("="*62)
    print("  HIT Attendance & Marks System — Final v5")
    print("  Hindusthan Institute of Technology, Coimbatore")
    print("="*62)
    print(f"  URL    : http://0.0.0.0:5000")
    print(f"  Share  : http://<your-wifi-ip>:5000")
    print(f"  Admin  : admin  /  admin123")
    print(f"  Staff  : staff1 /  staff123")
    if debug_mode:
        print("  Mode   : DEV (auto-reload on file changes, full error tracebacks in browser)")
    port = int(os.environ.get("PORT", 5000))
    print("="*62)
    app.run(host="0.0.0.0", port=port, debug=debug_mode, threaded=True)

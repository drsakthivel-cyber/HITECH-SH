"""
Hindusthan Institute of Technology
Attendance & Marks Management System — Final v5
Cloud-ready: Render + GitHub data persistence + Google Drive backup

Run locally : python3 server.py
Run on Render: gunicorn server:app --bind 0.0.0.0:$PORT --workers 1 --threads 4
"""

import json, os, re, io, datetime, hashlib, uuid, zipfile, logging, sqlite3, threading
import time, base64, mimetypes, secrets, urllib.request, urllib.parse, urllib.error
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
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
USE_POSTGRES = False
if DATABASE_URL and os.environ.get("USE_LOCAL_SQLITE", "") != "1":
    try:
        import psycopg2
        import psycopg2.pool
        from psycopg2.extras import Json as PgJson
        USE_POSTGRES = True
    except ImportError:
        log.warning("psycopg2 not installed; falling back to local SQLite database.")

if USE_POSTGRES:
    _pg_pool = None
    def _pool():
        global _pg_pool
        if _pg_pool is None:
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
        log.info("Database ready (PostgreSQL: kv_store, blob_store tables OK).")

    def db_get(key, default=None):
        with db_cursor() as cur:
            cur.execute("SELECT value FROM kv_store WHERE key = %s", (key,))
            row = cur.fetchone()
            return row[0] if row else default

    def _backend_db_set(key, value):
        with db_cursor(commit=True) as cur:
            cur.execute("""
                INSERT INTO kv_store (key, value, updated_at) VALUES (%s, %s, now())
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()
            """, (key, PgJson(value)))

    def _backend_db_delete(key):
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

    def _backend_db_all_with_ts():
        with db_cursor() as cur:
            cur.execute("SELECT key, value, EXTRACT(EPOCH FROM updated_at) FROM kv_store ORDER BY key")
            return {r[0]: (r[1], float(r[2] or 0.0)) for r in cur.fetchall()}

    def _backend_blob_set(key, content, content_type):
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

    def _backend_blob_delete(key):
        with db_cursor(commit=True) as cur:
            cur.execute("DELETE FROM blob_store WHERE key = %s", (key,))
            return cur.rowcount > 0

    def _backend_blob_delete_prefix(prefix):
        with db_cursor(commit=True) as cur:
            p = prefix.replace("%", r"\%") + "%"
            cur.execute("SELECT key FROM blob_store WHERE key LIKE %s", (p,))
            deleted = [r[0] for r in cur.fetchall()]
            if deleted:
                cur.execute("DELETE FROM blob_store WHERE key LIKE %s", (p,))
            return deleted

    def blob_list(prefix=""):
        with db_cursor() as cur:
            cur.execute("SELECT key FROM blob_store WHERE key LIKE %s ORDER BY key", (prefix.replace("%", r"\%") + "%",))
            return [r[0] for r in cur.fetchall()]

    def _backend_blob_all_with_ts():
        with db_cursor() as cur:
            cur.execute("SELECT key, content, content_type, EXTRACT(EPOCH FROM updated_at) FROM blob_store ORDER BY key")
            return {r[0]: (bytes(r[1]), r[2], float(r[3] or 0.0)) for r in cur.fetchall()}

    def db_restore_all(kv_items, blob_items, preserve_prefixes=("_system/",)):
        """Atomically replace kv_store (except preserved system prefixes) and blob_store."""
        with db_cursor(commit=True) as cur:
            if preserve_prefixes:
                conds = " AND ".join("key NOT LIKE %s" for _ in preserve_prefixes)
                params = [p.replace("%", r"\%") + "%" for p in preserve_prefixes]
                cur.execute(f"DELETE FROM kv_store WHERE {conds}", params)
            else:
                cur.execute("DELETE FROM kv_store")
            cur.execute("DELETE FROM blob_store")
            for k, v in kv_items.items():
                if any(k.startswith(p) for p in preserve_prefixes):
                    continue
                cur.execute("""
                    INSERT INTO kv_store (key, value, updated_at) VALUES (%s, %s, now())
                    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()
                """, (k, PgJson(v)))
            for k, (content, ctype) in blob_items.items():
                cur.execute("""
                    INSERT INTO blob_store (key, content, content_type, updated_at) VALUES (%s, %s, %s, now())
                    ON CONFLICT (key) DO UPDATE SET content = EXCLUDED.content,
                        content_type = EXCLUDED.content_type, updated_at = now()
                """, (k, psycopg2.Binary(content), ctype))

else:
    # Local development fallback: SQLite in local_data.db when DATABASE_URL is not set.
    _SQLITE_PATH = os.environ.get("SQLITE_DB_PATH") or str(Path(__file__).parent / "local_data.db")
    _sqlite_lock = threading.Lock()
    _sqlite_conn = None

    def _get_sqlite():
        global _sqlite_conn
        if _sqlite_conn is None:
            _sqlite_conn = sqlite3.connect(_SQLITE_PATH, check_same_thread=False)
        return _sqlite_conn

    @contextmanager
    def db_cursor(commit=False):
        with _sqlite_lock:
            conn = _get_sqlite()
            cur = conn.cursor()
            try:
                yield cur
                if commit:
                    conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                cur.close()

    def init_db():
        with db_cursor(commit=True) as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS kv_store (
                    key        TEXT PRIMARY KEY,
                    value      TEXT NOT NULL,
                    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS blob_store (
                    key          TEXT PRIMARY KEY,
                    content      BLOB NOT NULL,
                    content_type TEXT NOT NULL,
                    updated_at   TEXT NOT NULL DEFAULT (datetime('now'))
                )
            """)
        log.info(f"Database ready (Local SQLite: {_SQLITE_PATH}).")

    def db_get(key, default=None):
        with db_cursor() as cur:
            cur.execute("SELECT value FROM kv_store WHERE key = ?", (key,))
            row = cur.fetchone()
            return json.loads(row[0]) if row else default

    def _backend_db_set(key, value):
        with db_cursor(commit=True) as cur:
            cur.execute("""
                INSERT INTO kv_store (key, value, updated_at) VALUES (?, ?, datetime('now'))
                ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = datetime('now')
            """, (key, json.dumps(value, ensure_ascii=False)))

    def _backend_db_delete(key):
        with db_cursor(commit=True) as cur:
            cur.execute("DELETE FROM kv_store WHERE key = ?", (key,))
            return cur.rowcount > 0

    def db_exists(key):
        with db_cursor() as cur:
            cur.execute("SELECT 1 FROM kv_store WHERE key = ?", (key,))
            return cur.fetchone() is not None

    def db_list_keys(prefix):
        with db_cursor() as cur:
            esc_p = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            cur.execute("SELECT key FROM kv_store WHERE key LIKE ? ESCAPE '\\' ORDER BY key", (esc_p,))
            return [r[0] for r in cur.fetchall()]

    def db_all():
        with db_cursor() as cur:
            cur.execute("SELECT key, value FROM kv_store ORDER BY key")
            return {r[0]: json.loads(r[1]) for r in cur.fetchall()}

    def _backend_db_all_with_ts():
        with db_cursor() as cur:
            cur.execute("SELECT key, value, COALESCE(CAST(strftime('%s', updated_at) AS REAL), 0) FROM kv_store ORDER BY key")
            return {r[0]: (json.loads(r[1]), float(r[2] or 0.0)) for r in cur.fetchall()}

    def _backend_blob_set(key, content, content_type):
        with db_cursor(commit=True) as cur:
            cur.execute("""
                INSERT INTO blob_store (key, content, content_type, updated_at) VALUES (?, ?, ?, datetime('now'))
                ON CONFLICT(key) DO UPDATE SET content = excluded.content,
                    content_type = excluded.content_type, updated_at = datetime('now')
            """, (key, sqlite3.Binary(content), content_type))

    def blob_get(key):
        with db_cursor() as cur:
            cur.execute("SELECT content, content_type FROM blob_store WHERE key = ?", (key,))
            row = cur.fetchone()
            return (bytes(row[0]), row[1]) if row else None

    def _backend_blob_delete(key):
        with db_cursor(commit=True) as cur:
            cur.execute("DELETE FROM blob_store WHERE key = ?", (key,))
            return cur.rowcount > 0

    def _backend_blob_delete_prefix(prefix):
        with db_cursor(commit=True) as cur:
            esc_p = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            cur.execute("SELECT key FROM blob_store WHERE key LIKE ? ESCAPE '\\'", (esc_p,))
            deleted = [r[0] for r in cur.fetchall()]
            if deleted:
                cur.execute("DELETE FROM blob_store WHERE key LIKE ? ESCAPE '\\'", (esc_p,))
            return deleted

    def blob_list(prefix=""):
        with db_cursor() as cur:
            esc_p = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            cur.execute("SELECT key FROM blob_store WHERE key LIKE ? ESCAPE '\\' ORDER BY key", (esc_p,))
            return [r[0] for r in cur.fetchall()]

    def _backend_blob_all_with_ts():
        with db_cursor() as cur:
            cur.execute("SELECT key, content, content_type, COALESCE(CAST(strftime('%s', updated_at) AS REAL), 0) FROM blob_store ORDER BY key")
            return {r[0]: (bytes(r[1]), r[2], float(r[3] or 0.0)) for r in cur.fetchall()}

    def db_restore_all(kv_items, blob_items, preserve_prefixes=("_system/",)):
        """Atomically replace kv_store (except preserved system prefixes) and blob_store."""
        with db_cursor(commit=True) as cur:
            if preserve_prefixes:
                conds = " AND ".join("key NOT LIKE ? ESCAPE '\\'" for _ in preserve_prefixes)
                params = [
                    p.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
                    for p in preserve_prefixes
                ]
                cur.execute(f"DELETE FROM kv_store WHERE {conds}", params)
            else:
                cur.execute("DELETE FROM kv_store")
            cur.execute("DELETE FROM blob_store")
            for k, v in kv_items.items():
                if any(k.startswith(p) for p in preserve_prefixes):
                    continue
                cur.execute("""
                    INSERT INTO kv_store (key, value, updated_at) VALUES (?, ?, datetime('now'))
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = datetime('now')
                """, (k, json.dumps(v, ensure_ascii=False)))
            for k, (content, ctype) in blob_items.items():
                cur.execute("""
                    INSERT INTO blob_store (key, content, content_type, updated_at) VALUES (?, ?, ?, datetime('now'))
                    ON CONFLICT(key) DO UPDATE SET content = excluded.content,
                        content_type = excluded.content_type, updated_at = datetime('now')
                """, (k, sqlite3.Binary(content), ctype))

# ── Sync Metadata & Tombstone Helpers (shared across Postgres & SQLite) ───────
SYNC_TOMBSTONES_KEY = "_system/sync_tombstones.json"
_sync_notify_hook = None  # wired after sync scheduler state is defined

def _canon_json_hash(val):
    raw = json.dumps(val, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()

def _blob_hash(content):
    return hashlib.sha256(content).hexdigest()

def get_sync_tombstones():
    t = db_get(SYNC_TOMBSTONES_KEY, None)
    if not isinstance(t, dict):
        return {"kv": {}, "blob": {}}
    return {
        "kv": t.get("kv") if isinstance(t.get("kv"), dict) else {},
        "blob": t.get("blob") if isinstance(t.get("blob"), dict) else {},
    }

def _save_sync_tombstones(t):
    cutoff = time.time() - (90 * 86400)
    cleaned = {
        "kv": {k: float(ts) for k, ts in t.get("kv", {}).items() if float(ts) >= cutoff},
        "blob": {k: float(ts) for k, ts in t.get("blob", {}).items() if float(ts) >= cutoff},
    }
    _backend_db_set(SYNC_TOMBSTONES_KEY, cleaned)

def _tombstone_record(kind, keys, ts=None):
    if not keys:
        return
    ts_val = float(ts if ts is not None else time.time())
    t = get_sync_tombstones()
    bucket = t[kind]
    changed = False
    for k in keys:
        if k.startswith("_system/"):
            continue
        if ts_val > float(bucket.get(k, 0)):
            bucket[k] = ts_val
            changed = True
    if changed:
        _save_sync_tombstones(t)

def _tombstone_clear(kind, key):
    if key.startswith("_system/"):
        return
    t = get_sync_tombstones()
    if key in t[kind]:
        del t[kind][key]
        _save_sync_tombstones(t)

def _trigger_sync_hook(key):
    if key.startswith("_system/"):
        return
    if _sync_notify_hook is not None:
        _sync_notify_hook(key)

def db_set(key, value, from_sync=False):
    _backend_db_set(key, value)
    if not key.startswith("_system/"):
        _tombstone_clear("kv", key)
        if not from_sync:
            _trigger_sync_hook(key)

def db_delete(key, from_sync=False, tombstone_ts=None):
    deleted = _backend_db_delete(key)
    if not key.startswith("_system/") and (deleted or from_sync):
        _tombstone_record("kv", [key], ts=tombstone_ts)
        if not from_sync:
            _trigger_sync_hook(key)
    return deleted

def blob_set(key, content, content_type, from_sync=False):
    _backend_blob_set(key, content, content_type)
    if not key.startswith("_system/"):
        _tombstone_clear("blob", key)
        if not from_sync:
            _trigger_sync_hook(key)

def blob_delete(key, from_sync=False, tombstone_ts=None):
    deleted = _backend_blob_delete(key)
    if not key.startswith("_system/") and (deleted or from_sync):
        _tombstone_record("blob", [key], ts=tombstone_ts)
        if not from_sync:
            _trigger_sync_hook(key)
    return deleted

def blob_delete_prefix(prefix, from_sync=False):
    deleted_keys = _backend_blob_delete_prefix(prefix)
    if deleted_keys:
        _tombstone_record("blob", deleted_keys)
        if not from_sync:
            _trigger_sync_hook(prefix)
    return deleted_keys

def db_meta_all():
    out = {}
    for k, (val, ts) in _backend_db_all_with_ts().items():
        if k.startswith("_system/"):
            continue
        out[k] = {"hash": _canon_json_hash(val), "updated_at": ts}
    return out

def blob_meta_all():
    out = {}
    for k, (content, ctype, ts) in _backend_blob_all_with_ts().items():
        if k.startswith("_system/"):
            continue
        out[k] = {
            "hash": _blob_hash(content),
            "content_type": ctype,
            "size": len(content),
            "updated_at": ts,
        }
    return out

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
STAFF_FILE          = DATA / "staff.json"
TIMETABLE_FILE      = DATA / "timetable.json"
TIMETABLE_GEN_FILE  = DATA / "timetable_generator.json"
TIMETABLE_TERMS_FILE = DATA / "timetable_terms.json"
SUBS_FILE           = DATA / "substitutions.json"
IQAC_FILE      = DATA / "iqac_files.json"
HR_FILE        = DATA / "hr_recruitment.json"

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
# AUTO-BACKUP (GOOGLE DRIVE / APPS SCRIPT / LOCAL SYNC FOLDER) & FULL RESTORE
# Every write endpoint calls background_backup(label). When auto-backup is
# enabled in Admin Panel, edits are debounced and a complete ZIP snapshot of
# kv_store + blob_store is uploaded to Google Drive (via OAuth 2.0 or Apps
# Script webhook) and/or saved to a local folder (e.g. Google Drive Desktop).
# ══════════════════════════════════════════════════════════════════════════════
BACKUP_CONFIG_KEY  = "_system/backup_config.json"
BACKUP_HISTORY_KEY = "_system/backup_history.json"
_KNOWN_BLOB_PREFIXES = ("logos/", "student_photos/", "staff_photos/", "iqac/", "hr/")

_backup_lock = threading.Lock()
_backup_state = {
    "pending": False,
    "last_label": "",
    "last_change_ts": 0.0,
    "running": False,
}
_oauth_states = {}  # state_token -> {"created_at": ts, "redirect_uri": url}
_scheduler_started = False
_scheduler_start_lock = threading.Lock()

def _default_backup_config():
    return {
        "auto_enabled": False,
        "mode": "gdrive_oauth",  # "gdrive_oauth" | "apps_script" | "local_folder" | "none"
        "debounce_seconds": 45,
        "interval_hours": 24,
        "keep_count": 20,
        "local_folder": os.environ.get("BACKUP_LOCAL_DIR", "").strip(),
        "also_save_local": False,
        "gdrive_client_id": os.environ.get("GDRIVE_CLIENT_ID", "").strip(),
        "gdrive_client_secret": os.environ.get("GDRIVE_CLIENT_SECRET", "").strip(),
        "gdrive_refresh_token": os.environ.get("GDRIVE_REFRESH_TOKEN", "").strip(),
        "gdrive_access_token": "",
        "gdrive_token_expiry": 0,
        "gdrive_email": "",
        "gdrive_folder_name": os.environ.get("GDRIVE_FOLDER_NAME", "HIT_Attendance_Backups").strip() or "HIT_Attendance_Backups",
        "gdrive_folder_id": os.environ.get("GDRIVE_FOLDER_ID", "").strip(),
        "apps_script_url": os.environ.get("GDRIVE_APPS_SCRIPT_URL", "").strip(),
        "apps_script_secret": os.environ.get("GDRIVE_APPS_SCRIPT_SECRET", "").strip(),
        "last_success_ts": 0.0,
        "last_error": "",
    }

def get_backup_config():
    cfg = _default_backup_config()
    saved = db_get(BACKUP_CONFIG_KEY, {})
    if isinstance(saved, dict):
        for k, v in saved.items():
            if v is not None and v != "":
                cfg[k] = v
            elif k in ("auto_enabled", "also_save_local"):
                cfg[k] = bool(v)
            elif k in ("debounce_seconds", "interval_hours", "keep_count", "gdrive_token_expiry", "last_success_ts"):
                cfg[k] = v
            elif k == "mode" and v:
                cfg[k] = v
    return cfg

def save_backup_config(cfg):
    db_set(BACKUP_CONFIG_KEY, cfg)

def get_backup_history():
    hist = db_get(BACKUP_HISTORY_KEY, [])
    return hist if isinstance(hist, list) else []

def _append_backup_history(entry):
    hist = get_backup_history()
    hist.insert(0, entry)
    db_set(BACKUP_HISTORY_KEY, hist[:25])

def _http_json(url, method="GET", data_bytes=None, headers=None, timeout=60):
    req = urllib.request.Request(url, data=data_bytes, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            ctype = resp.headers.get("Content-Type", "")
            if "json" in ctype or raw.lstrip().startswith((b"{", b"[")):
                return json.loads(raw.decode("utf-8"))
            return {"raw": raw}
    except urllib.error.HTTPError as e:
        err_body = e.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"HTTP {e.code}: {err_body[:400]}")

def _http_bytes(url, headers=None, timeout=120):
    req = urllib.request.Request(url, method="GET", headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read()
    except urllib.error.HTTPError as e:
        err_body = e.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"HTTP {e.code}: {err_body[:400]}")

def _gdrive_get_access_token(cfg):
    if not cfg.get("gdrive_refresh_token"):
        raise RuntimeError("Google Drive is not connected yet. Click 'Connect Google Drive' in Admin Panel.")
    if not cfg.get("gdrive_client_id") or not cfg.get("gdrive_client_secret"):
        raise RuntimeError("Google OAuth Client ID and Client Secret are required.")
    now = time.time()
    if cfg.get("gdrive_access_token") and now < float(cfg.get("gdrive_token_expiry") or 0) - 60:
        return cfg["gdrive_access_token"]
    body = urllib.parse.urlencode({
        "client_id": cfg["gdrive_client_id"],
        "client_secret": cfg["gdrive_client_secret"],
        "refresh_token": cfg["gdrive_refresh_token"],
        "grant_type": "refresh_token",
    }).encode("utf-8")
    try:
        tok = _http_json(
            "https://oauth2.googleapis.com/token",
            method="POST",
            data_bytes=body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=30,
        )
    except RuntimeError as e:
        if "invalid_grant" in str(e):
            cfg["gdrive_access_token"] = ""
            cfg["gdrive_token_expiry"] = 0
            save_backup_config(cfg)
            raise RuntimeError("Google Drive token expired or revoked (invalid_grant). Please reconnect Google Drive.")
        raise
    cfg["gdrive_access_token"] = tok["access_token"]
    cfg["gdrive_token_expiry"] = now + int(tok.get("expires_in", 3600))
    save_backup_config(cfg)
    return cfg["gdrive_access_token"]

def _gdrive_ensure_folder(token, cfg):
    headers = {"Authorization": f"Bearer {token}"}
    fid = (cfg.get("gdrive_folder_id") or "").strip()
    if fid:
        try:
            meta = _http_json(
                f"https://www.googleapis.com/drive/v3/files/{urllib.parse.quote(fid)}?fields=id,name,trashed,mimeType",
                headers=headers,
            )
            if not meta.get("trashed") and meta.get("mimeType") == "application/vnd.google-apps.folder":
                return fid
        except Exception:
            pass
    folder_name = (cfg.get("gdrive_folder_name") or "HIT_Attendance_Backups").strip() or "HIT_Attendance_Backups"
    safe_q_name = folder_name.replace("\\", "\\\\").replace("'", "\\'")
    q = f"mimeType='application/vnd.google-apps.folder' and name='{safe_q_name}' and trashed=false"
    res = _http_json(
        f"https://www.googleapis.com/drive/v3/files?q={urllib.parse.quote(q)}&fields=files(id,name)&pageSize=5",
        headers=headers,
    )
    files = res.get("files") or []
    if files:
        fid = files[0]["id"]
    else:
        created = _http_json(
            "https://www.googleapis.com/drive/v3/files?fields=id,name",
            method="POST",
            data_bytes=json.dumps({
                "name": folder_name,
                "mimeType": "application/vnd.google-apps.folder",
            }).encode("utf-8"),
            headers={**headers, "Content-Type": "application/json"},
        )
        fid = created["id"]
    cfg["gdrive_folder_id"] = fid
    save_backup_config(cfg)
    return fid

def _gdrive_list_backups(cfg):
    token = _gdrive_get_access_token(cfg)
    fid = _gdrive_ensure_folder(token, cfg)
    q = f"'{fid}' in parents and trashed=false and name contains 'HIT_Backup_'"
    url = (
        "https://www.googleapis.com/drive/v3/files?"
        + urllib.parse.urlencode({
            "q": q,
            "orderBy": "createdTime desc",
            "pageSize": 50,
            "fields": "files(id,name,size,createdTime,webViewLink)",
        })
    )
    res = _http_json(url, headers={"Authorization": f"Bearer {token}"})
    out = []
    for f in res.get("files") or []:
        out.append({
            "source": "gdrive_oauth",
            "id": f.get("id"),
            "name": f.get("name"),
            "size": int(f.get("size") or 0),
            "created_at": f.get("createdTime") or "",
            "url": f.get("webViewLink") or "",
        })
    return out

def _gdrive_upload_zip(cfg, filename, zip_bytes):
    token = _gdrive_get_access_token(cfg)
    fid = _gdrive_ensure_folder(token, cfg)
    boundary = f"----HITBackupBoundary{uuid.uuid4().hex}"
    meta_part = json.dumps({"name": filename, "parents": [fid]}).encode("utf-8")
    body = (
        f"--{boundary}\r\n"
        f"Content-Type: application/json; charset=UTF-8\r\n\r\n"
    ).encode("utf-8") + meta_part + (
        f"\r\n--{boundary}\r\n"
        f"Content-Type: application/zip\r\n\r\n"
    ).encode("utf-8") + zip_bytes + f"\r\n--{boundary}--\r\n".encode("utf-8")

    uploaded = _http_json(
        "https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,name,size,createdTime,webViewLink",
        method="POST",
        data_bytes=body,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": f"multipart/related; boundary={boundary}",
        },
        timeout=120,
    )
    keep = max(1, int(cfg.get("keep_count") or 20))
    try:
        all_files = _gdrive_list_backups(cfg)
        for old in all_files[keep:]:
            if old.get("id"):
                _http_json(
                    f"https://www.googleapis.com/drive/v3/files/{urllib.parse.quote(old['id'])}",
                    method="DELETE",
                    headers={"Authorization": f"Bearer {token}"},
                )
    except Exception as e:
        log.warning(f"Drive old-backup prune warning: {e}")
    return uploaded

def _gdrive_download_file(cfg, file_id):
    token = _gdrive_get_access_token(cfg)
    return _http_bytes(
        f"https://www.googleapis.com/drive/v3/files/{urllib.parse.quote(file_id)}?alt=media",
        headers={"Authorization": f"Bearer {token}"},
        timeout=120,
    )

def _apps_script_call(cfg, payload):
    url = (cfg.get("apps_script_url") or "").strip()
    if not url:
        raise RuntimeError("Google Apps Script Web App URL is not configured.")
    body = json.dumps({
        **payload,
        "secret": cfg.get("apps_script_secret") or "",
        "folder_name": (cfg.get("gdrive_folder_name") or "HIT_Attendance_Backups").strip() or "HIT_Attendance_Backups",
    }).encode("utf-8")
    res = _http_json(url, method="POST", data_bytes=body, headers={"Content-Type": "application/json"}, timeout=120)
    if isinstance(res, dict) and res.get("error"):
        raise RuntimeError(res["error"])
    return res

def _apps_script_upload_zip(cfg, filename, zip_bytes):
    return _apps_script_call(cfg, {
        "action": "upload",
        "filename": filename,
        "data_b64": base64.b64encode(zip_bytes).decode("ascii"),
        "keep_count": max(1, int(cfg.get("keep_count") or 20)),
    })

def _apps_script_list_backups(cfg):
    res = _apps_script_call(cfg, {"action": "list"})
    out = []
    for f in (res.get("files") or []):
        out.append({
            "source": "apps_script",
            "id": f.get("id"),
            "name": f.get("name"),
            "size": int(f.get("size") or 0),
            "created_at": f.get("created_at") or "",
            "url": f.get("url") or "",
        })
    return out

def _apps_script_download_file(cfg, file_id):
    res = _apps_script_call(cfg, {"action": "download", "file_id": file_id})
    b64 = res.get("data_b64")
    if not b64:
        raise RuntimeError("Apps Script did not return backup file content.")
    return base64.b64decode(b64)

def _local_folder_upload_zip(folder_path, filename, zip_bytes, keep_count):
    folder = Path(folder_path).expanduser()
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / filename
    tmp_path = folder / f".{filename}.{uuid.uuid4().hex[:8]}.tmp"
    tmp_path.write_bytes(zip_bytes)
    os.replace(tmp_path, target)
    keep = max(1, int(keep_count or 20))
    zips = sorted(
        [p for p in folder.glob("HIT_Backup_*.zip") if p.is_file()],
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    for old in zips[keep:]:
        try:
            old.unlink()
        except Exception:
            pass
    return str(target)

def _local_folder_list_backups(folder_path):
    if not folder_path:
        return []
    folder = Path(folder_path).expanduser()
    if not folder.exists() or not folder.is_dir():
        return []
    zips = sorted(
        [p for p in folder.glob("HIT_Backup_*.zip") if p.is_file()],
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )[:50]
    out = []
    for p in zips:
        st = p.stat()
        out.append({
            "source": "local_folder",
            "id": p.name,
            "name": p.name,
            "size": st.st_size,
            "created_at": datetime.datetime.fromtimestamp(st.st_mtime).isoformat(timespec="seconds"),
            "url": "",
        })
    return out

def _local_folder_read_file(folder_path, filename):
    if not folder_path:
        raise RuntimeError("Local backup folder is not configured.")
    safe_name = Path(filename).name
    if safe_name != filename or not safe_name.endswith(".zip"):
        raise RuntimeError("Invalid backup filename.")
    target = Path(folder_path).expanduser() / safe_name
    if not target.is_file():
        raise RuntimeError("Backup file not found in local folder.")
    return target.read_bytes()

def build_backup_zip():
    """Build a ZIP of all application data (kv_store + blob_store, excluding internal _system/ config)."""
    buf = io.BytesIO()
    blob_meta = {}
    kv_count = 0
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for key, value in db_all().items():
            if key.startswith("_system/"):
                continue
            zf.writestr(f"data/{key}", json.dumps(value, ensure_ascii=False, indent=2))
            kv_count += 1
        for key in blob_list(""):
            res = blob_get(key)
            if not res:
                continue
            content, ctype = res
            zf.writestr(f"data/{key}", content)
            blob_meta[key] = ctype
        zf.writestr("data/_blob_meta.json", json.dumps(blob_meta, ensure_ascii=False, indent=2))
        zf.writestr("data/_backup_info.json", json.dumps({
            "app": "HIT Attendance & Marks System",
            "created_at": datetime.datetime.now().isoformat(timespec="seconds"),
            "kv_count": kv_count,
            "blob_count": len(blob_meta),
        }, indent=2))
    buf.seek(0)
    return buf.read()

def _guess_mime_from_bytes(key, raw):
    if raw[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if raw[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if raw[:4] == b"%PDF":
        return "application/pdf"
    if raw[:4] in (b"GIF8",):
        return "image/gif"
    if raw[:4] == b"RIFF" and raw[8:12] == b"WEBP":
        return "image/webp"
    guessed, _ = mimetypes.guess_type(key)
    return guessed or "application/octet-stream"

def _save_pre_restore_snapshot():
    ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    snap_bytes = build_backup_zip()
    for base_dir in (BASE / "pre_restore_backups", Path("/tmp/hit_pre_restore_backups")):
        try:
            base_dir.mkdir(parents=True, exist_ok=True)
            out = base_dir / f"PreRestore_{ts}.zip"
            out.write_bytes(snap_bytes)
            return str(out)
        except Exception:
            continue
    return ""

def _parse_zip_entries(zip_bytes):
    """Validate a backup ZIP and parse its kv_store and blob_store contents."""
    if not zip_bytes:
        raise ValueError("Backup file is empty.")
    try:
        zf = zipfile.ZipFile(io.BytesIO(zip_bytes), "r")
    except zipfile.BadZipFile:
        raise ValueError("Invalid ZIP file. Please choose a valid HIT_Backup_*.zip file.")

    with zf:
        bad = zf.testzip()
        if bad is not None:
            raise ValueError(f"Corrupted file inside ZIP archive: {bad}")

        entries = {}
        for info in zf.infolist():
            if info.is_dir():
                continue
            norm = info.filename.replace("\\", "/").lstrip("/")
            rel = norm[5:] if norm.startswith("data/") else norm
            if not rel or ".." in rel.split("/") or rel.startswith("/"):
                continue
            entries[rel] = zf.read(info.filename)

        if not entries:
            raise ValueError("No data records found inside this ZIP.")

        blob_meta = {}
        if "_blob_meta.json" in entries:
            try:
                loaded_meta = json.loads(entries["_blob_meta.json"].decode("utf-8"))
                if isinstance(loaded_meta, dict):
                    blob_meta = loaded_meta
            except Exception:
                blob_meta = {}

        kv_items = {}
        blob_items = {}
        for rel, raw in entries.items():
            if rel in ("_blob_meta.json", "_backup_info.json") or rel.startswith("_system/"):
                continue
            if rel in blob_meta:
                blob_items[rel] = (raw, blob_meta[rel] or _guess_mime_from_bytes(rel, raw))
            elif any(rel.startswith(p) for p in _KNOWN_BLOB_PREFIXES):
                blob_items[rel] = (raw, _guess_mime_from_bytes(rel, raw))
            elif rel.endswith(".json"):
                try:
                    kv_items[rel] = json.loads(raw.decode("utf-8"))
                except Exception as e:
                    raise ValueError(f"Corrupted JSON record '{rel}': {e}")
            else:
                try:
                    kv_items[rel] = json.loads(raw.decode("utf-8"))
                except Exception:
                    blob_items[rel] = (raw, _guess_mime_from_bytes(rel, raw))

        if not kv_items and not blob_items:
            raise ValueError("Backup ZIP does not contain any valid database records.")

    return kv_items, blob_items

def restore_from_zip_bytes(zip_bytes, source_desc="upload"):
    """Validate and atomically restore kv_store + blob_store from a backup ZIP."""
    kv_items, blob_items = _parse_zip_entries(zip_bytes)
    if not kv_items:
        raise ValueError("Backup ZIP does not contain any valid database records (kv_store).")

    pre_snap = _save_pre_restore_snapshot()
    db_restore_all(kv_items, blob_items, preserve_prefixes=("_system/",))
    _append_backup_history({
        "type": "restore",
        "ts": datetime.datetime.now().isoformat(timespec="seconds"),
        "trigger": source_desc,
        "status": "ok",
        "filename": source_desc,
        "size": len(zip_bytes),
        "message": f"Restored {len(kv_items)} JSON records and {len(blob_items)} binary files.",
    })
    log.info(f"Database restored from {source_desc}: {len(kv_items)} kv, {len(blob_items)} blobs.")
    return {
        "kv_restored": len(kv_items),
        "blobs_restored": len(blob_items),
        "pre_restore_snapshot": pre_snap,
    }

# ── Smart Merge Engine (for ZIP Merge & Two-Way Sync) ─────────────────────────
def _item_ts(item):
    if not isinstance(item, dict):
        return ""
    return str(item.get("updated_at") or item.get("last_updated") or item.get("created_at") or "")

def _merge_dict_fill(primary, secondary):
    """Return a copy of primary dict with any missing/blank keys filled from secondary."""
    out = dict(primary)
    for k, v in secondary.items():
        if k not in out or out[k] in (None, ""):
            out[k] = v
    return out

def _merge_list_by_id(local_list, remote_list, id_field="id", prefer="remote"):
    """Merge two lists of dicts by id_field without dropping items from either side."""
    if not isinstance(local_list, list):
        local_list = []
    if not isinstance(remote_list, list):
        remote_list = []
    merged_map = {}
    order = []

    def _add(item, source):
        if not isinstance(item, dict):
            return
        iid = item.get(id_field)
        if not iid:
            iid = f"__anon_{_canon_json_hash(item)}"
        if iid not in merged_map:
            merged_map[iid] = dict(item)
            order.append(iid)
        else:
            existing = merged_map[iid]
            ts_ex = _item_ts(existing)
            ts_in = _item_ts(item)
            if ts_ex and ts_in and ts_ex != ts_in:
                win, lose = (item, existing) if ts_in > ts_ex else (existing, item)
            elif prefer == source:
                win, lose = item, existing
            else:
                win, lose = existing, item
            merged_map[iid] = _merge_dict_fill(win, lose)

    for it in local_list:
        _add(it, "local")
    for it in remote_list:
        _add(it, "remote")
    return [merged_map[k] for k in order]

def _merge_students(local_list, remote_list, prefer="remote"):
    merged = _merge_list_by_id(local_list, remote_list, id_field="id", prefer=prefer)
    # Also deduplicate by (roll, section) if the same student was imported separately on both sides
    seen_roll = {}
    deduped = []
    for st in merged:
        rk = (str(st.get("roll") or "").strip().upper(), str(st.get("section") or "").strip())
        if rk[0]:
            if rk in seen_roll:
                idx = seen_roll[rk]
                if prefer == "remote":
                    deduped[idx] = _merge_dict_fill(st, deduped[idx])
                else:
                    deduped[idx] = _merge_dict_fill(deduped[idx], st)
                continue
            seen_roll[rk] = len(deduped)
        deduped.append(st)
    for i, st in enumerate(deduped, 1):
        st["sno"] = i
    return deduped

def _merge_profiles(local_dict, remote_dict, prefer="remote"):
    if not isinstance(local_dict, dict):
        local_dict = {}
    if not isinstance(remote_dict, dict):
        remote_dict = {}
    out = {}
    for sid in set(local_dict.keys()) | set(remote_dict.keys()):
        lv = local_dict.get(sid)
        rv = remote_dict.get(sid)
        if lv is None:
            out[sid] = rv
        elif rv is None:
            out[sid] = lv
        elif isinstance(lv, dict) and isinstance(rv, dict):
            lt = str(lv.get("updated_at") or "")
            rt = str(rv.get("updated_at") or "")
            if lt and rt and lt != rt:
                win, lose = (rv, lv) if rt > lt else (lv, rv)
            elif prefer == "remote":
                win, lose = rv, lv
            else:
                win, lose = lv, rv
            out[sid] = _merge_dict_fill(win, lose)
        else:
            out[sid] = rv if prefer == "remote" else lv
    return out

def _merge_timetable(local_tt, remote_tt, prefer="remote"):
    if not isinstance(local_tt, dict):
        local_tt = {}
    if not isinstance(remote_tt, dict):
        remote_tt = {}
    primary, secondary = (remote_tt, local_tt) if prefer == "remote" else (local_tt, remote_tt)
    out = dict(primary)
    ls = local_tt.get("schedules") if isinstance(local_tt.get("schedules"), dict) else {}
    rs = remote_tt.get("schedules") if isinstance(remote_tt.get("schedules"), dict) else {}
    merged_sched = {}
    for sec in set(ls.keys()) | set(rs.keys()):
        l_sec = ls.get(sec) if isinstance(ls.get(sec), dict) else {}
        r_sec = rs.get(sec) if isinstance(rs.get(sec), dict) else {}
        sec_out = {}
        for day in set(l_sec.keys()) | set(r_sec.keys()):
            l_day = l_sec.get(day) if isinstance(l_sec.get(day), dict) else {}
            r_day = r_sec.get(day) if isinstance(r_sec.get(day), dict) else {}
            day_out = {}
            for p in set(l_day.keys()) | set(r_day.keys()):
                lv = l_day.get(p)
                rv = r_day.get(p)
                if not lv:
                    day_out[p] = rv
                elif not rv:
                    day_out[p] = lv
                else:
                    day_out[p] = rv if prefer == "remote" else lv
            sec_out[day] = day_out
        merged_sched[sec] = sec_out
    out["schedules"] = merged_sched
    if not out.get("periods") and secondary.get("periods"):
        out["periods"] = secondary["periods"]
    if isinstance(primary.get("meta"), dict) or isinstance(secondary.get("meta"), dict):
        out["meta"] = _merge_dict_fill(primary.get("meta") or {}, secondary.get("meta") or {})
    return out

def _smart_merge_kv(key, local_val, remote_val, prefer="remote"):
    """Merge a conflicting kv_store value without losing records from either database."""
    if local_val is None:
        return remote_val
    if remote_val is None:
        return local_val
    if _canon_json_hash(local_val) == _canon_json_hash(remote_val):
        return local_val

    if key == "students.json":
        return _merge_students(local_val, remote_val, prefer=prefer)
    if key in ("staff.json", "subject_groups.json", "substitutions.json", "timetable_terms.json"):
        return _merge_list_by_id(local_val, remote_val, id_field="id", prefer=prefer)
    if key == "student_profile_fields.json":
        return _merge_list_by_id(local_val, remote_val, id_field="key", prefer=prefer)
    if key == "student_profiles.json":
        return _merge_profiles(local_val, remote_val, prefer=prefer)
    if key == "timetable.json":
        return _merge_timetable(local_val, remote_val, prefer=prefer)
    if key == "iqac_files.json" and isinstance(local_val, dict) and isinstance(remote_val, dict):
        prim, sec = (remote_val, local_val) if prefer == "remote" else (local_val, remote_val)
        years = sorted(set((local_val.get("academic_years") or [])) | set((remote_val.get("academic_years") or [])))
        items = _merge_list_by_id(local_val.get("items") or [], remote_val.get("items") or [], id_field="id", prefer=prefer)
        out = _merge_dict_fill(prim, sec)
        out["academic_years"] = years
        out["items"] = items
        return out
    if key == "hr_recruitment.json" and isinstance(local_val, dict) and isinstance(remote_val, dict):
        prim, sec = (remote_val, local_val) if prefer == "remote" else (local_val, remote_val)
        out = _merge_dict_fill(prim, sec)
        out["vacancies"] = _merge_list_by_id(local_val.get("vacancies") or [], remote_val.get("vacancies") or [], id_field="id", prefer=prefer)
        out["candidates"] = _merge_list_by_id(local_val.get("candidates") or [], remote_val.get("candidates") or [], id_field="id", prefer=prefer)
        return out
    if isinstance(local_val, dict) and isinstance(remote_val, dict):
        # attendance/*, marks/*, endsem/*, config.json, users.json
        prim, sec = (remote_val, local_val) if prefer == "remote" else (local_val, remote_val)
        merged = dict(sec)
        merged.update(prim)
        if key == "config.json":
            # Union exam names and section lists when merging configs
            if isinstance(local_val.get("sections"), list) and isinstance(remote_val.get("sections"), list):
                merged["sections"] = list(dict.fromkeys(prim.get("sections", []) + sec.get("sections", [])))
            if isinstance(local_val.get("exams"), list) and isinstance(remote_val.get("exams"), list):
                merged["exams"] = list(dict.fromkeys(prim.get("exams", []) + sec.get("exams", [])))
        return merged

    return remote_val if prefer == "remote" else local_val

def merge_from_zip_bytes(zip_bytes, source_desc="merge-upload"):
    """Safely merge a backup ZIP into the existing database without wiping current data."""
    kv_items, blob_items = _parse_zip_entries(zip_bytes)
    pre_snap = _save_pre_restore_snapshot()

    added_kv = 0
    merged_kv = 0
    unchanged_kv = 0
    added_blobs = 0
    updated_blobs = 0

    for k, incoming_val in kv_items.items():
        if k.startswith("_system/"):
            continue
        existing_val = db_get(k, None)
        if existing_val is None:
            db_set(k, incoming_val, from_sync=True)
            added_kv += 1
        else:
            # Prefer incoming records when merging historical/external ZIP, while keeping all existing entries
            merged = _smart_merge_kv(k, existing_val, incoming_val, prefer="local")
            if _canon_json_hash(merged) != _canon_json_hash(existing_val):
                db_set(k, merged, from_sync=True)
                merged_kv += 1
            else:
                unchanged_kv += 1

    for k, (content, ctype) in blob_items.items():
        if k.startswith("_system/"):
            continue
        existing_blob = blob_get(k)
        if existing_blob is None:
            blob_set(k, content, ctype, from_sync=True)
            added_blobs += 1
        elif _blob_hash(existing_blob[0]) != _blob_hash(content):
            # Keep existing local blob by default if already present; only fill missing blobs
            pass

    _append_backup_history({
        "type": "merge",
        "ts": datetime.datetime.now().isoformat(timespec="seconds"),
        "trigger": source_desc,
        "status": "ok",
        "filename": source_desc,
        "size": len(zip_bytes),
        "message": f"Merged ZIP: +{added_kv} new, {merged_kv} combined, {unchanged_kv} unchanged JSON; +{added_blobs} new files.",
    })
    log.info(f"Database merged from {source_desc}: +{added_kv} new, {merged_kv} combined kv; +{added_blobs} blobs.")
    return {
        "kv_added": added_kv,
        "kv_merged": merged_kv,
        "kv_unchanged": unchanged_kv,
        "blobs_added": added_blobs,
        "blobs_updated": updated_blobs,
        "pre_restore_snapshot": pre_snap,
    }

def execute_backup(trigger="manual"):
    """Build a backup ZIP and push it to configured cloud/local destinations."""
    with _backup_lock:
        _backup_state["running"] = True
        try:
            cfg = get_backup_config()
            mode = cfg.get("mode") or "none"
            local_dir = (cfg.get("local_folder") or "").strip()
            also_local = bool(cfg.get("also_save_local"))
            if mode == "none" and not (also_local and local_dir):
                raise RuntimeError("No backup destination configured. Select Google Drive or a Local Folder first.")

            zip_bytes = build_backup_zip()
            ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"HIT_Backup_{ts}.zip"
            destinations = []

            if mode == "gdrive_oauth":
                res = _gdrive_upload_zip(cfg, filename, zip_bytes)
                destinations.append(f"Google Drive ({res.get('name', filename)})")
            elif mode == "apps_script":
                _apps_script_upload_zip(cfg, filename, zip_bytes)
                destinations.append("Google Drive (Apps Script)")
            elif mode == "local_folder":
                if not local_dir:
                    raise RuntimeError("Local backup folder path is empty.")
                _local_folder_upload_zip(local_dir, filename, zip_bytes, cfg.get("keep_count", 20))
                destinations.append(f"Folder ({local_dir})")

            if mode != "local_folder" and also_local and local_dir:
                _local_folder_upload_zip(local_dir, filename, zip_bytes, cfg.get("keep_count", 20))
                destinations.append(f"Folder ({local_dir})")

            cfg = get_backup_config()
            cfg["last_success_ts"] = time.time()
            cfg["last_error"] = ""
            save_backup_config(cfg)

            entry = {
                "type": "backup",
                "ts": datetime.datetime.now().isoformat(timespec="seconds"),
                "trigger": trigger,
                "status": "ok",
                "filename": filename,
                "size": len(zip_bytes),
                "message": "Saved to " + " + ".join(destinations),
            }
            _append_backup_history(entry)
            log.info(f"Backup OK [{trigger}]: {filename} ({len(zip_bytes)} bytes) -> {', '.join(destinations)}")
            return {"ok": True, **entry}
        except Exception as e:
            err = str(e)
            log.warning(f"Backup failed [{trigger}]: {err}")
            try:
                cfg = get_backup_config()
                cfg["last_error"] = err
                save_backup_config(cfg)
                _append_backup_history({
                    "type": "backup",
                    "ts": datetime.datetime.now().isoformat(timespec="seconds"),
                    "trigger": trigger,
                    "status": "error",
                    "filename": "",
                    "size": 0,
                    "message": err,
                })
            except Exception:
                pass
            return {"ok": False, "error": err}
        finally:
            _backup_state["running"] = False

def _backup_scheduler_loop():
    while True:
        time.sleep(10)
        try:
            cfg = get_backup_config()
            if not cfg.get("auto_enabled"):
                continue
            mode = cfg.get("mode") or "none"
            local_dir = (cfg.get("local_folder") or "").strip()
            if mode == "none" and not (cfg.get("also_save_local") and local_dir):
                continue

            now = time.time()
            debounce = max(10, int(cfg.get("debounce_seconds") or 45))
            if _backup_state["pending"] and (now - _backup_state["last_change_ts"] >= debounce):
                label = _backup_state["last_label"] or "change"
                _backup_state["pending"] = False
                execute_backup(trigger=f"auto:{label}")
                continue

            interval_h = float(cfg.get("interval_hours") or 0)
            last_ok = float(cfg.get("last_success_ts") or 0)
            if interval_h > 0 and (now - last_ok >= interval_h * 3600):
                execute_backup(trigger="scheduled")
        except Exception as e:
            log.warning(f"Backup scheduler tick error: {e}")

def start_backup_scheduler():
    global _scheduler_started
    if os.environ.get("DISABLE_SCHEDULERS") == "1":
        return
    with _scheduler_start_lock:
        if _scheduler_started:
            return
        # Avoid starting twice in Flask's outer reloader process
        if os.environ.get("FLASK_DEBUG") == "1" and os.environ.get("WERKZEUG_RUN_MAIN") != "true":
            return
        t = threading.Thread(target=_backup_scheduler_loop, daemon=True, name="hit-auto-backup")
        t.start()
        _scheduler_started = True

start_backup_scheduler()

def background_backup(label="auto"):
    """Mark data as changed so the debounced auto-backup worker uploads a fresh ZIP."""
    _backup_state["pending"] = True
    _backup_state["last_label"] = label
    _backup_state["last_change_ts"] = time.time()

# ══════════════════════════════════════════════════════════════════════════════
# TWO-WAY CLOUD SYNC (LOCAL LAN SERVER <-> RENDER CLOUD SERVER)
# Local server (e.g. 172.16.0.90:5000) initiates periodic & on-change two-way
# sync against Render (https://attendance-hit.onrender.com). Both databases keep
# identical kv_store + blob_store contents using 3-way hash tracking + smart
# merge + deletion tombstones, so neither offline edits nor cloud edits are lost.
# ══════════════════════════════════════════════════════════════════════════════
SYNC_CONFIG_KEY  = "_system/sync_config.json"
SYNC_STATE_KEY   = "_system/sync_state.json"
SYNC_HISTORY_KEY = "_system/sync_history.json"

_sync_lock = threading.Lock()
_sync_runtime = {
    "pending": False,
    "last_change_ts": 0.0,
    "running": False,
}
_sync_scheduler_started = False
_sync_scheduler_lock = threading.Lock()

def _default_sync_config():
    return {
        "enabled": os.environ.get("SYNC_ENABLED", "0") == "1",
        "remote_url": os.environ.get("SYNC_REMOTE_URL", "https://attendance-hit.onrender.com").strip().rstrip("/"),
        "sync_secret": os.environ.get("SYNC_SECRET", "").strip(),
        "remote_user": os.environ.get("SYNC_REMOTE_USER", "admin").strip(),
        "remote_pass": os.environ.get("SYNC_REMOTE_PASS", "").strip(),
        "interval_seconds": max(15, int(os.environ.get("SYNC_INTERVAL_SECONDS", "60") or 60)),
        "sync_on_change": True,
        "last_sync_ts": 0.0,
        "last_error": "",
        "last_summary": "",
    }

def get_sync_config():
    cfg = _default_sync_config()
    saved = db_get(SYNC_CONFIG_KEY, {})
    if isinstance(saved, dict):
        for k, v in saved.items():
            if k in ("enabled", "sync_on_change"):
                cfg[k] = bool(v)
            elif k in ("interval_seconds", "last_sync_ts"):
                cfg[k] = v
            elif v is not None and v != "":
                cfg[k] = v
    cfg["remote_url"] = str(cfg.get("remote_url") or "").strip().rstrip("/")
    return cfg

def save_sync_config(cfg):
    _backend_db_set(SYNC_CONFIG_KEY, cfg)

def get_sync_state():
    st = db_get(SYNC_STATE_KEY, None)
    if not isinstance(st, dict):
        return {"kv": {}, "blob": {}}
    return {
        "kv": st.get("kv") if isinstance(st.get("kv"), dict) else {},
        "blob": st.get("blob") if isinstance(st.get("blob"), dict) else {},
    }

def save_sync_state(st):
    _backend_db_set(SYNC_STATE_KEY, st)

def get_sync_history():
    h = db_get(SYNC_HISTORY_KEY, [])
    return h if isinstance(h, list) else []

def _append_sync_history(entry):
    hist = get_sync_history()
    hist.insert(0, entry)
    _backend_db_set(SYNC_HISTORY_KEY, hist[:25])

def _public_sync_config(cfg):
    return {
        "enabled": bool(cfg.get("enabled")),
        "remote_url": cfg.get("remote_url") or "",
        "has_sync_secret": bool(cfg.get("sync_secret")),
        "remote_user": cfg.get("remote_user") or "admin",
        "has_remote_pass": bool(cfg.get("remote_pass")),
        "interval_seconds": int(cfg.get("interval_seconds") or 60),
        "sync_on_change": bool(cfg.get("sync_on_change", True)),
        "last_sync_ts": float(cfg.get("last_sync_ts") or 0),
        "last_error": cfg.get("last_error") or "",
        "last_summary": cfg.get("last_summary") or "",
        "pending": bool(_sync_runtime.get("pending")),
        "running": bool(_sync_runtime.get("running")),
    }

def _sync_headers(cfg):
    hdrs = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "HIT-Attendance-Sync/1.0",
    }
    if cfg.get("sync_secret"):
        hdrs["X-Sync-Secret"] = cfg["sync_secret"]
    if cfg.get("remote_user") and cfg.get("remote_pass"):
        hdrs["X-Sync-User"] = cfg["remote_user"]
        hdrs["X-Sync-Pass"] = cfg["remote_pass"]
    return hdrs

def _sync_request(cfg, path, payload=None, timeout=60):
    base = (cfg.get("remote_url") or "").strip().rstrip("/")
    if not base:
        raise RuntimeError("Remote Server URL is not configured (e.g. https://attendance-hit.onrender.com).")
    if not (base.startswith("http://") or base.startswith("https://")):
        raise RuntimeError("Remote Server URL must start with https:// or http://")
    url = base + path
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    method = "POST" if payload is not None else "GET"
    return _http_json(url, method=method, data_bytes=data, headers=_sync_headers(cfg), timeout=timeout)

def test_sync_connection(cfg=None):
    cfg = cfg or get_sync_config()
    res = _sync_request(cfg, "/api/sync/manifest", payload=None, timeout=60)
    if not res.get("ok"):
        raise RuntimeError(res.get("error") or "Remote server did not confirm sync readiness.")
    return {
        "ok": True,
        "remote_kv_count": len(res.get("kv") or {}),
        "remote_blob_count": len(res.get("blob") or {}),
        "server_time": res.get("server_time"),
    }

def execute_sync(trigger="manual"):
    """Run one complete two-way sync cycle between this database and remote_url."""
    if not _sync_lock.acquire(blocking=False):
        return {"ok": False, "error": "Sync is already running."}
    _sync_runtime["running"] = True
    try:
        cfg = get_sync_config()
        if not cfg.get("remote_url"):
            raise RuntimeError("Remote Server URL is not set.")
        if not cfg.get("sync_secret") and not (cfg.get("remote_user") and cfg.get("remote_pass")):
            raise RuntimeError("Enter Remote Admin Password or Sync Secret first.")

        remote_manifest = _sync_request(cfg, "/api/sync/manifest", payload=None, timeout=60)
        if not remote_manifest.get("ok"):
            raise RuntimeError(remote_manifest.get("error") or "Failed to fetch remote manifest.")

        r_kv_meta = remote_manifest.get("kv") or {}
        r_blob_meta = remote_manifest.get("blob") or {}
        r_tomb = remote_manifest.get("tombstones") or {}
        r_kv_tomb = r_tomb.get("kv") or {}
        r_blob_tomb = r_tomb.get("blob") or {}

        l_kv_meta = db_meta_all()
        l_blob_meta = blob_meta_all()
        l_tomb = get_sync_tombstones()
        l_kv_tomb = l_tomb.get("kv") or {}
        l_blob_tomb = l_tomb.get("blob") or {}

        state = get_sync_state()
        prev_kv = state["kv"]
        prev_blob = state["blob"]

        pull_kv_keys = []
        conflict_kv_keys = []
        push_kv_keys = []
        delete_local_kv = []
        delete_remote_kv = {}

        all_kv_keys = sorted(set(l_kv_meta.keys()) | set(r_kv_meta.keys()))
        for k in all_kv_keys:
            l_info = l_kv_meta.get(k)
            r_info = r_kv_meta.get(k)
            prev_hash = prev_kv.get(k)

            if l_info and not r_info:
                del_ts = float(r_kv_tomb.get(k) or 0)
                if del_ts and prev_hash and l_info["hash"] == prev_hash and del_ts >= l_info["updated_at"]:
                    delete_local_kv.append((k, del_ts))
                elif del_ts and del_ts > l_info["updated_at"] and not prev_hash:
                    delete_local_kv.append((k, del_ts))
                else:
                    push_kv_keys.append(k)
            elif r_info and not l_info:
                del_ts = float(l_kv_tomb.get(k) or 0)
                if del_ts and prev_hash and r_info["hash"] == prev_hash and del_ts >= r_info["updated_at"]:
                    delete_remote_kv[k] = del_ts
                elif del_ts and del_ts > r_info["updated_at"] and not prev_hash:
                    delete_remote_kv[k] = del_ts
                else:
                    pull_kv_keys.append(k)
            else:
                lh = l_info["hash"]
                rh = r_info["hash"]
                if lh == rh:
                    prev_kv[k] = lh
                    continue
                if prev_hash:
                    l_changed = (lh != prev_hash)
                    r_changed = (rh != prev_hash)
                    if l_changed and not r_changed:
                        push_kv_keys.append(k)
                    elif r_changed and not l_changed:
                        pull_kv_keys.append(k)
                    else:
                        conflict_kv_keys.append(k)
                else:
                    conflict_kv_keys.append(k)

        pull_blob_keys = []
        push_blob_keys = []
        delete_local_blob = []
        delete_remote_blob = {}

        all_blob_keys = sorted(set(l_blob_meta.keys()) | set(r_blob_meta.keys()))
        for k in all_blob_keys:
            l_info = l_blob_meta.get(k)
            r_info = r_blob_meta.get(k)
            prev_hash = prev_blob.get(k)

            if l_info and not r_info:
                del_ts = float(r_blob_tomb.get(k) or 0)
                if del_ts and prev_hash and l_info["hash"] == prev_hash and del_ts >= l_info["updated_at"]:
                    delete_local_blob.append((k, del_ts))
                else:
                    push_blob_keys.append(k)
            elif r_info and not l_info:
                del_ts = float(l_blob_tomb.get(k) or 0)
                if del_ts and prev_hash and r_info["hash"] == prev_hash and del_ts >= r_info["updated_at"]:
                    delete_remote_blob[k] = del_ts
                else:
                    pull_blob_keys.append(k)
            else:
                lh = l_info["hash"]
                rh = r_info["hash"]
                if lh == rh:
                    prev_blob[k] = lh
                    continue
                if prev_hash:
                    l_changed = (lh != prev_hash)
                    r_changed = (rh != prev_hash)
                    if l_changed and not r_changed:
                        push_blob_keys.append(k)
                    elif r_changed and not l_changed:
                        pull_blob_keys.append(k)
                    elif r_info["updated_at"] >= l_info["updated_at"]:
                        pull_blob_keys.append(k)
                    else:
                        push_blob_keys.append(k)
                else:
                    if r_info["updated_at"] > l_info["updated_at"]:
                        pull_blob_keys.append(k)
                    else:
                        push_blob_keys.append(k)

        pulled_kv_cnt = 0
        merged_kv_cnt = 0
        pulled_blob_cnt = 0
        deleted_local_cnt = 0

        # Apply remote deletions locally
        for k, del_ts in delete_local_kv:
            db_delete(k, from_sync=True, tombstone_ts=del_ts)
            prev_kv.pop(k, None)
            deleted_local_cnt += 1
        for k, del_ts in delete_local_blob:
            blob_delete(k, from_sync=True, tombstone_ts=del_ts)
            prev_blob.pop(k, None)
            deleted_local_cnt += 1

        # Pull remote JSONs (pure pulls + conflicts) and blobs
        need_kv_pull = pull_kv_keys + conflict_kv_keys
        if need_kv_pull or pull_blob_keys:
            pull_res = _sync_request(cfg, "/api/sync/pull", payload={
                "kv_keys": need_kv_pull,
                "blob_keys": pull_blob_keys,
            }, timeout=90)
            if not pull_res.get("ok"):
                raise RuntimeError(pull_res.get("error") or "Failed to pull updates from remote.")
            pulled_kv = pull_res.get("kv") or {}
            pulled_blobs = pull_res.get("blob") or {}

            for k in pull_kv_keys:
                if k in pulled_kv:
                    val = pulled_kv[k]["value"]
                    db_set(k, val, from_sync=True)
                    prev_kv[k] = _canon_json_hash(val)
                    pulled_kv_cnt += 1

            for k in conflict_kv_keys:
                if k not in pulled_kv:
                    continue
                r_val = pulled_kv[k]["value"]
                r_ts = float(pulled_kv[k].get("updated_at") or 0)
                l_val = db_get(k, None)
                l_ts = float((l_kv_meta.get(k) or {}).get("updated_at") or 0)
                prefer = "remote" if r_ts >= l_ts else "local"
                merged = _smart_merge_kv(k, l_val, r_val, prefer=prefer)
                m_hash = _canon_json_hash(merged)
                r_hash = _canon_json_hash(r_val)
                if m_hash != _canon_json_hash(l_val):
                    db_set(k, merged, from_sync=True)
                if m_hash != r_hash:
                    push_kv_keys.append(k)
                else:
                    prev_kv[k] = m_hash
                merged_kv_cnt += 1

            for k, binfo in pulled_blobs.items():
                raw = base64.b64decode(binfo["b64"])
                ctype = binfo.get("content_type") or "application/octet-stream"
                blob_set(k, raw, ctype, from_sync=True)
                prev_blob[k] = _blob_hash(raw)
                pulled_blob_cnt += 1

        # Push local updates & tombstones to remote
        pushed_kv_cnt = 0
        pushed_blob_cnt = 0
        deleted_remote_cnt = len(delete_remote_kv) + len(delete_remote_blob)
        if push_kv_keys or push_blob_keys or delete_remote_kv or delete_remote_blob:
            kv_payload = {}
            for k in push_kv_keys:
                val = db_get(k, None)
                if val is None:
                    continue
                kv_payload[k] = {
                    "value": val,
                    "updated_at": float((l_kv_meta.get(k) or {}).get("updated_at") or time.time()),
                    "base_hash": prev_kv.get(k),
                }
            blob_payload = {}
            for k in push_blob_keys:
                b = blob_get(k)
                if not b:
                    continue
                raw, ctype = b
                blob_payload[k] = {
                    "b64": base64.b64encode(raw).decode("ascii"),
                    "content_type": ctype,
                    "updated_at": float((l_blob_meta.get(k) or {}).get("updated_at") or time.time()),
                }

            push_res = _sync_request(cfg, "/api/sync/push", payload={
                "kv": kv_payload,
                "blob": blob_payload,
                "tombstones": {"kv": delete_remote_kv, "blob": delete_remote_blob},
            }, timeout=120)
            if not push_res.get("ok"):
                raise RuntimeError(push_res.get("error") or "Failed to push updates to remote.")

            # If server detected an in-flight concurrent edit and merged, apply its merged copy locally
            for k, m_val in (push_res.get("merged_kv") or {}).items():
                db_set(k, m_val, from_sync=True)
                prev_kv[k] = _canon_json_hash(m_val)
                merged_kv_cnt += 1

            for k, item in kv_payload.items():
                if k not in (push_res.get("merged_kv") or {}):
                    prev_kv[k] = _canon_json_hash(item["value"])
                pushed_kv_cnt += 1
            for k in blob_payload.keys():
                raw_b = blob_get(k)
                if raw_b:
                    prev_blob[k] = _blob_hash(raw_b[0])
                pushed_blob_cnt += 1
            for k in delete_remote_kv.keys():
                prev_kv.pop(k, None)
            for k in delete_remote_blob.keys():
                prev_blob.pop(k, None)

        save_sync_state({"kv": prev_kv, "blob": prev_blob})
        summary = (
            f"Synced ✓ Pushed {pushed_kv_cnt} records/{pushed_blob_cnt} files, "
            f"Pulled {pulled_kv_cnt} records/{pulled_blob_cnt} files, "
            f"Merged {merged_kv_cnt}, Deleted {deleted_local_cnt + deleted_remote_cnt}."
        )
        cfg = get_sync_config()
        cfg["last_sync_ts"] = time.time()
        cfg["last_error"] = ""
        cfg["last_summary"] = summary
        save_sync_config(cfg)

        entry = {
            "ts": datetime.datetime.now().isoformat(timespec="seconds"),
            "trigger": trigger,
            "status": "ok",
            "message": summary,
        }
        _append_sync_history(entry)
        log.info(f"Two-way sync OK [{trigger}]: {summary}")
        return {
            "ok": True,
            "pushed_kv": pushed_kv_cnt,
            "pushed_blob": pushed_blob_cnt,
            "pulled_kv": pulled_kv_cnt,
            "pulled_blob": pulled_blob_cnt,
            "merged_kv": merged_kv_cnt,
            "deleted": deleted_local_cnt + deleted_remote_cnt,
            "message": summary,
        }
    except Exception as e:
        err = str(e)
        log.warning(f"Two-way sync failed [{trigger}]: {err}")
        try:
            cfg = get_sync_config()
            cfg["last_error"] = err
            save_sync_config(cfg)
            _append_sync_history({
                "ts": datetime.datetime.now().isoformat(timespec="seconds"),
                "trigger": trigger,
                "status": "error",
                "message": err,
            })
        except Exception:
            pass
        return {"ok": False, "error": err}
    finally:
        _sync_runtime["running"] = False
        _sync_lock.release()

def background_sync(label="change"):
    _sync_runtime["pending"] = True
    _sync_runtime["last_change_ts"] = time.time()

_sync_notify_hook = background_sync

def _sync_scheduler_loop():
    while True:
        time.sleep(5)
        try:
            cfg = get_sync_config()
            if not cfg.get("enabled") or not cfg.get("remote_url"):
                continue
            now = time.time()
            if cfg.get("sync_on_change", True) and _sync_runtime["pending"] and (now - _sync_runtime["last_change_ts"] >= 5):
                _sync_runtime["pending"] = False
                execute_sync(trigger="auto:change")
                continue
            interval_s = max(15, int(cfg.get("interval_seconds") or 60))
            last_ts = float(cfg.get("last_sync_ts") or 0)
            if now - last_ts >= interval_s:
                execute_sync(trigger="scheduled")
        except Exception as e:
            log.warning(f"Sync scheduler tick error: {e}")

def start_sync_scheduler():
    global _sync_scheduler_started
    if os.environ.get("DISABLE_SCHEDULERS") == "1":
        return
    with _sync_scheduler_lock:
        if _sync_scheduler_started:
            return
        if os.environ.get("FLASK_DEBUG") == "1" and os.environ.get("WERKZEUG_RUN_MAIN") != "true":
            return
        t = threading.Thread(target=_sync_scheduler_loop, daemon=True, name="hit-two-way-sync")
        t.start()
        _sync_scheduler_started = True

start_sync_scheduler()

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
# BACKUP & RESTORE ENDPOINTS (ZIP download, Google Drive OAuth, Apps Script,
# Local Folder sync, Cloud backup list, and atomic ZIP/Cloud Restore)
# ══════════════════════════════════════════════════════════════════════════════
def _public_backup_config(cfg):
    cb_url = ""
    try:
        cb_url = request.url_root.rstrip("/") + "/api/backup/gdrive/callback"
    except RuntimeError:
        pass
    return {
        "auto_enabled": bool(cfg.get("auto_enabled")),
        "mode": cfg.get("mode") or "gdrive_oauth",
        "debounce_seconds": int(cfg.get("debounce_seconds") or 45),
        "interval_hours": float(cfg.get("interval_hours") or 24),
        "keep_count": int(cfg.get("keep_count") or 20),
        "local_folder": cfg.get("local_folder") or "",
        "also_save_local": bool(cfg.get("also_save_local")),
        "gdrive_client_id": cfg.get("gdrive_client_id") or "",
        "has_client_secret": bool(cfg.get("gdrive_client_secret")),
        "gdrive_connected": bool(cfg.get("gdrive_refresh_token")),
        "gdrive_email": cfg.get("gdrive_email") or "",
        "gdrive_folder_name": cfg.get("gdrive_folder_name") or "HIT_Attendance_Backups",
        "gdrive_folder_id": cfg.get("gdrive_folder_id") or "",
        "apps_script_url": cfg.get("apps_script_url") or "",
        "has_apps_script_secret": bool(cfg.get("apps_script_secret")),
        "last_success_ts": cfg.get("last_success_ts") or 0,
        "last_error": cfg.get("last_error") or "",
        "callback_url": cb_url,
    }

@app.route("/api/backup/download")
@admin_required
def backup_download():
    """Download all data (everything in DB) as a ZIP right now."""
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
    """Sanity-check view of what's currently in the database + auto-backup status."""
    cfg = get_backup_config()
    return jsonify({
        "students": db_exists("students.json"),
        "attendance_files": len(db_list_keys("attendance/")),
        "marks_files": len(db_list_keys("marks/")),
        "endsem_files": len(db_list_keys("endsem/")),
        "student_profiles": len(load_json(PROFILES_FILE, {})) if db_exists("student_profiles.json") else 0,
        "blob_files": len(blob_list("")),
        "auto_enabled": bool(cfg.get("auto_enabled")),
        "mode": cfg.get("mode") or "gdrive_oauth",
        "gdrive_connected": bool(cfg.get("gdrive_refresh_token")),
        "gdrive_email": cfg.get("gdrive_email") or "",
        "pending": bool(_backup_state.get("pending")),
        "running": bool(_backup_state.get("running")),
        "last_success_ts": cfg.get("last_success_ts") or 0,
        "last_error": cfg.get("last_error") or "",
    })

@app.route("/api/backup/config", methods=["GET"])
@admin_required
def backup_config_get():
    cfg = get_backup_config()
    return jsonify({
        "config": _public_backup_config(cfg),
        "history": get_backup_history(),
    })

@app.route("/api/backup/config", methods=["POST"])
@admin_required
def backup_config_save():
    body = request.get_json(force=True) or {}
    cfg = get_backup_config()

    if "auto_enabled" in body:
        cfg["auto_enabled"] = bool(body["auto_enabled"])
    if body.get("mode") in ("gdrive_oauth", "apps_script", "local_folder", "none"):
        cfg["mode"] = body["mode"]
    if "debounce_seconds" in body:
        cfg["debounce_seconds"] = max(10, min(3600, int(body["debounce_seconds"] or 45)))
    if "interval_hours" in body:
        cfg["interval_hours"] = max(0.0, min(720.0, float(body["interval_hours"] or 0)))
    if "keep_count" in body:
        cfg["keep_count"] = max(1, min(200, int(body["keep_count"] or 20)))
    if "local_folder" in body:
        cfg["local_folder"] = str(body["local_folder"] or "").strip()
    if "also_save_local" in body:
        cfg["also_save_local"] = bool(body["also_save_local"])
    if "gdrive_client_id" in body:
        cfg["gdrive_client_id"] = str(body["gdrive_client_id"] or "").strip()
    if "gdrive_client_secret" in body and str(body["gdrive_client_secret"]).strip():
        cfg["gdrive_client_secret"] = str(body["gdrive_client_secret"]).strip()
    if "gdrive_folder_name" in body:
        new_fn = str(body["gdrive_folder_name"] or "").strip() or "HIT_Attendance_Backups"
        if new_fn != cfg.get("gdrive_folder_name"):
            cfg["gdrive_folder_id"] = ""
        cfg["gdrive_folder_name"] = new_fn
    if "gdrive_folder_id" in body:
        cfg["gdrive_folder_id"] = str(body["gdrive_folder_id"] or "").strip()
    if "apps_script_url" in body:
        cfg["apps_script_url"] = str(body["apps_script_url"] or "").strip()
    if "apps_script_secret" in body and str(body["apps_script_secret"]).strip():
        cfg["apps_script_secret"] = str(body["apps_script_secret"]).strip()

    cfg["last_error"] = ""
    save_backup_config(cfg)
    return jsonify({"ok": True, "config": _public_backup_config(cfg)})

@app.route("/api/backup/run-now", methods=["POST"])
@admin_required
def backup_run_now():
    res = execute_backup(trigger="manual")
    status = 200 if res.get("ok") else 400
    return jsonify({**res, "history": get_backup_history()}), status

@app.route("/api/backup/gdrive/auth")
@admin_required
def backup_gdrive_auth():
    cfg = get_backup_config()
    if not cfg.get("gdrive_client_id") or not cfg.get("gdrive_client_secret"):
        return redirect("/?tab=admin&gdrive_err=" + urllib.parse.quote("Enter Google OAuth Client ID & Secret and click Save Settings first."))
    state = secrets.token_urlsafe(24)
    redirect_uri = request.url_root.rstrip("/") + "/api/backup/gdrive/callback"
    now = time.time()
    # Prune expired states (>15 min)
    for k in list(_oauth_states.keys()):
        if now - _oauth_states[k]["created_at"] > 900:
            _oauth_states.pop(k, None)
    _oauth_states[state] = {"created_at": now, "redirect_uri": redirect_uri}
    params = urllib.parse.urlencode({
        "client_id": cfg["gdrive_client_id"],
        "redirect_uri": redirect_uri,
        "response_type": "code",
        "scope": "https://www.googleapis.com/auth/drive.file",
        "access_type": "offline",
        "prompt": "consent",
        "state": state,
    })
    return redirect("https://accounts.google.com/o/oauth2/v2/auth?" + params)

@app.route("/api/backup/gdrive/callback")
def backup_gdrive_callback():
    if session.get("role") != "admin":
        return redirect("/login")
    err = request.args.get("error")
    if err:
        return redirect("/?tab=admin&gdrive_err=" + urllib.parse.quote(f"Google authorization cancelled/failed: {err}"))
    code = request.args.get("code", "")
    state = request.args.get("state", "")
    state_info = _oauth_states.pop(state, None)
    if not code or not state_info:
        return redirect("/?tab=admin&gdrive_err=" + urllib.parse.quote("Invalid or expired OAuth state. Please try connecting again."))

    cfg = get_backup_config()
    try:
        body = urllib.parse.urlencode({
            "code": code,
            "client_id": cfg["gdrive_client_id"],
            "client_secret": cfg["gdrive_client_secret"],
            "redirect_uri": state_info["redirect_uri"],
            "grant_type": "authorization_code",
        }).encode("utf-8")
        tok = _http_json(
            "https://oauth2.googleapis.com/token",
            method="POST",
            data_bytes=body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=30,
        )
        refresh_tok = tok.get("refresh_token") or cfg.get("gdrive_refresh_token")
        if not refresh_tok:
            raise RuntimeError("Google did not return a refresh token. Remove app access in Google Account permissions and reconnect.")
        cfg["gdrive_refresh_token"] = refresh_tok
        cfg["gdrive_access_token"] = tok.get("access_token", "")
        cfg["gdrive_token_expiry"] = time.time() + int(tok.get("expires_in", 3600))
        cfg["last_error"] = ""
        # Best-effort lookup of Drive user email and ensure folder exists
        try:
            about = _http_json(
                "https://www.googleapis.com/drive/v3/about?fields=user(emailAddress,displayName)",
                headers={"Authorization": f"Bearer {cfg['gdrive_access_token']}"},
            )
            cfg["gdrive_email"] = (about.get("user") or {}).get("emailAddress", "")
        except Exception:
            pass
        save_backup_config(cfg)
        try:
            _gdrive_ensure_folder(cfg["gdrive_access_token"], cfg)
        except Exception:
            pass
        return redirect("/?tab=admin&gdrive=connected")
    except Exception as e:
        return redirect("/?tab=admin&gdrive_err=" + urllib.parse.quote(str(e)))

@app.route("/api/backup/gdrive/disconnect", methods=["POST"])
@admin_required
def backup_gdrive_disconnect():
    cfg = get_backup_config()
    cfg["gdrive_refresh_token"] = ""
    cfg["gdrive_access_token"] = ""
    cfg["gdrive_token_expiry"] = 0
    cfg["gdrive_email"] = ""
    cfg["gdrive_folder_id"] = ""
    save_backup_config(cfg)
    return jsonify({"ok": True, "config": _public_backup_config(cfg)})

@app.route("/api/backup/list")
@admin_required
def backup_list_remote():
    cfg = get_backup_config()
    mode = cfg.get("mode") or "none"
    local_dir = (cfg.get("local_folder") or "").strip()
    items = []
    errors = []
    if mode == "gdrive_oauth" and cfg.get("gdrive_refresh_token"):
        try:
            items.extend(_gdrive_list_backups(cfg))
        except Exception as e:
            errors.append(f"Google Drive: {e}")
    elif mode == "apps_script" and cfg.get("apps_script_url"):
        try:
            items.extend(_apps_script_list_backups(cfg))
        except Exception as e:
            errors.append(f"Apps Script: {e}")
    if local_dir and (mode == "local_folder" or cfg.get("also_save_local")):
        try:
            items.extend(_local_folder_list_backups(local_dir))
        except Exception as e:
            errors.append(f"Local folder: {e}")
    return jsonify({"files": items, "errors": errors})

def _handle_zip_upload_action(handler_fn, action_label):
    f = request.files.get("file")
    if not f or not f.filename:
        return jsonify({"error": f"Please select a backup .zip file to {action_label}."}), 400
    try:
        zip_bytes = f.read()
        res = handler_fn(zip_bytes, source_desc=f"{action_label}:{Path(f.filename).name}")
        return jsonify({"ok": True, **res})
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        log.exception(f"{action_label.title()} from uploaded ZIP failed")
        return jsonify({"error": f"{action_label.title()} failed: {e}"}), 500

def _handle_zip_remote_action(handler_fn, action_label):
    body = request.get_json(force=True) or {}
    source = body.get("source")
    file_id = body.get("file_id") or ""
    name = body.get("name") or file_id
    if not source or not file_id:
        return jsonify({"error": "Missing source or file_id."}), 400
    cfg = get_backup_config()
    try:
        if source == "gdrive_oauth":
            zip_bytes = _gdrive_download_file(cfg, file_id)
        elif source == "apps_script":
            zip_bytes = _apps_script_download_file(cfg, file_id)
        elif source == "local_folder":
            zip_bytes = _local_folder_read_file((cfg.get("local_folder") or "").strip(), file_id)
        else:
            return jsonify({"error": f"Unsupported source: {source}"}), 400
        res = handler_fn(zip_bytes, source_desc=f"{action_label}:{source}:{name}")
        return jsonify({"ok": True, **res})
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        log.exception(f"Remote {action_label} failed")
        return jsonify({"error": f"Remote {action_label} failed: {e}"}), 500

@app.route("/api/backup/restore", methods=["POST"])
@admin_required
def backup_restore_upload():
    """Restore full database from an uploaded HIT_Backup_*.zip file (replaces existing data)."""
    return _handle_zip_upload_action(restore_from_zip_bytes, "restore")

@app.route("/api/backup/restore-remote", methods=["POST"])
@admin_required
def backup_restore_remote():
    """Download a backup from Google Drive / Apps Script / Local Folder and restore it."""
    return _handle_zip_remote_action(restore_from_zip_bytes, "restore")

@app.route("/api/backup/merge", methods=["POST"])
@admin_required
def backup_merge_upload():
    """Merge records from an uploaded HIT_Backup_*.zip into the existing database."""
    return _handle_zip_upload_action(merge_from_zip_bytes, "merge")

@app.route("/api/backup/merge-remote", methods=["POST"])
@admin_required
def backup_merge_remote():
    """Download a backup from Google Drive / Apps Script / Local Folder and merge it."""
    return _handle_zip_remote_action(merge_from_zip_bytes, "merge")

# ── Two-Way Sync Endpoints ────────────────────────────────────────────────────
def sync_auth_required(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if session.get("user") and session.get("role") == "admin":
            return f(*args, **kwargs)
        cfg = get_sync_config()
        secret = (cfg.get("sync_secret") or os.environ.get("SYNC_SECRET", "")).strip()
        hdr_secret = (request.headers.get("X-Sync-Secret") or "").strip()
        if secret and hdr_secret and secrets.compare_digest(secret, hdr_secret):
            return f(*args, **kwargs)
        hdr_user = (request.headers.get("X-Sync-User") or "").strip()
        hdr_pass = request.headers.get("X-Sync-Pass") or ""
        if hdr_user and hdr_pass:
            users = get_users()
            u = users.get(hdr_user)
            if u and u.get("role") == "admin" and secrets.compare_digest(u.get("password", ""), hash_pw(hdr_pass)):
                return f(*args, **kwargs)
        return jsonify({"error": "Sync authentication failed. Check Admin credentials or Sync Secret."}), 401
    return wrapper

@app.route("/api/sync/manifest", methods=["GET"])
@sync_auth_required
def sync_manifest():
    return jsonify({
        "ok": True,
        "server_time": time.time(),
        "kv": db_meta_all(),
        "blob": blob_meta_all(),
        "tombstones": get_sync_tombstones(),
    })

@app.route("/api/sync/pull", methods=["POST"])
@sync_auth_required
def sync_pull():
    body = request.get_json(force=True) or {}
    kv_keys = [k for k in (body.get("kv_keys") or []) if isinstance(k, str) and not k.startswith("_system/")]
    blob_keys = [k for k in (body.get("blob_keys") or []) if isinstance(k, str) and not k.startswith("_system/")]

    kv_all_ts = _backend_db_all_with_ts()
    kv_out = {}
    for k in kv_keys:
        if k in kv_all_ts:
            val, ts = kv_all_ts[k]
            kv_out[k] = {"value": val, "updated_at": ts}

    blob_all_ts = _backend_blob_all_with_ts()
    blob_out = {}
    for k in blob_keys:
        if k in blob_all_ts:
            raw, ctype, ts = blob_all_ts[k]
            blob_out[k] = {
                "b64": base64.b64encode(raw).decode("ascii"),
                "content_type": ctype,
                "updated_at": ts,
            }

    return jsonify({"ok": True, "kv": kv_out, "blob": blob_out})

@app.route("/api/sync/push", methods=["POST"])
@sync_auth_required
def sync_push():
    body = request.get_json(force=True) or {}
    kv_in = body.get("kv") or {}
    blob_in = body.get("blob") or {}
    tomb_in = body.get("tombstones") or {}

    kv_all_ts = _backend_db_all_with_ts()
    blob_all_ts = _backend_blob_all_with_ts()
    merged_kv = {}
    applied_kv = 0
    applied_blob = 0
    deleted_cnt = 0

    for k, del_ts in (tomb_in.get("kv") or {}).items():
        if not isinstance(k, str) or k.startswith("_system/"):
            continue
        cur = kv_all_ts.get(k)
        if cur is None or float(del_ts or 0) >= cur[1]:
            if db_delete(k, from_sync=True, tombstone_ts=float(del_ts or time.time())):
                deleted_cnt += 1

    for k, del_ts in (tomb_in.get("blob") or {}).items():
        if not isinstance(k, str) or k.startswith("_system/"):
            continue
        cur = blob_all_ts.get(k)
        if cur is None or float(del_ts or 0) >= cur[2]:
            if blob_delete(k, from_sync=True, tombstone_ts=float(del_ts or time.time())):
                deleted_cnt += 1

    for k, item in kv_in.items():
        if not isinstance(k, str) or k.startswith("_system/") or not isinstance(item, dict):
            continue
        in_val = item.get("value")
        base_hash = item.get("base_hash")
        in_ts = float(item.get("updated_at") or time.time())
        cur = kv_all_ts.get(k)
        if cur is None:
            db_set(k, in_val, from_sync=True)
            applied_kv += 1
        else:
            cur_val, cur_ts = cur
            cur_hash = _canon_json_hash(cur_val)
            if cur_hash == _canon_json_hash(in_val):
                continue
            if base_hash and cur_hash == base_hash:
                db_set(k, in_val, from_sync=True)
                applied_kv += 1
            else:
                prefer = "remote" if in_ts >= cur_ts else "local"
                merged = _smart_merge_kv(k, cur_val, in_val, prefer=prefer)
                if _canon_json_hash(merged) != cur_hash:
                    db_set(k, merged, from_sync=True)
                    applied_kv += 1
                merged_kv[k] = merged

    for k, binfo in blob_in.items():
        if not isinstance(k, str) or k.startswith("_system/") or not isinstance(binfo, dict):
            continue
        raw = base64.b64decode(binfo["b64"])
        ctype = binfo.get("content_type") or _guess_mime_from_bytes(k, raw)
        in_ts = float(binfo.get("updated_at") or time.time())
        cur = blob_all_ts.get(k)
        if cur is None or in_ts >= cur[2]:
            blob_set(k, raw, ctype, from_sync=True)
            applied_blob += 1

    return jsonify({
        "ok": True,
        "applied_kv": applied_kv,
        "applied_blob": applied_blob,
        "deleted": deleted_cnt,
        "merged_kv": merged_kv,
    })

@app.route("/api/sync/config", methods=["GET"])
@admin_required
def sync_config_get():
    cfg = get_sync_config()
    return jsonify({
        "config": _public_sync_config(cfg),
        "history": get_sync_history(),
    })

@app.route("/api/sync/config", methods=["POST"])
@admin_required
def sync_config_save():
    body = request.get_json(force=True) or {}
    cfg = get_sync_config()
    if "enabled" in body:
        cfg["enabled"] = bool(body["enabled"])
    if "remote_url" in body:
        cfg["remote_url"] = str(body["remote_url"] or "").strip().rstrip("/")
    if "sync_secret" in body and str(body["sync_secret"]).strip():
        cfg["sync_secret"] = str(body["sync_secret"]).strip()
    if "clear_sync_secret" in body and body["clear_sync_secret"]:
        cfg["sync_secret"] = ""
    if "remote_user" in body:
        cfg["remote_user"] = str(body["remote_user"] or "").strip() or "admin"
    if "remote_pass" in body and str(body["remote_pass"]).strip():
        cfg["remote_pass"] = str(body["remote_pass"]).strip()
    if "interval_seconds" in body:
        cfg["interval_seconds"] = max(15, min(86400, int(body["interval_seconds"] or 60)))
    if "sync_on_change" in body:
        cfg["sync_on_change"] = bool(body["sync_on_change"])
    cfg["last_error"] = ""
    save_sync_config(cfg)
    return jsonify({"ok": True, "config": _public_sync_config(cfg)})

@app.route("/api/sync/test", methods=["POST"])
@admin_required
def sync_test_endpoint():
    body = request.get_json(silent=True) or {}
    cfg = get_sync_config()
    if body.get("remote_url"):
        cfg["remote_url"] = str(body["remote_url"]).strip().rstrip("/")
    if body.get("remote_user"):
        cfg["remote_user"] = str(body["remote_user"]).strip()
    if body.get("remote_pass"):
        cfg["remote_pass"] = str(body["remote_pass"]).strip()
    if body.get("sync_secret"):
        cfg["sync_secret"] = str(body["sync_secret"]).strip()
    try:
        res = test_sync_connection(cfg)
        return jsonify(res)
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400

@app.route("/api/sync/run-now", methods=["POST"])
@admin_required
def sync_run_now():
    res = execute_sync(trigger="manual")
    status = 200 if res.get("ok") else 400
    return jsonify({**res, "history": get_sync_history()}), status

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

def _pdf_text(v):
    from xml.sax.saxutils import escape as xml_escape
    if v is None:
        return ""
    return xml_escape(str(v).strip())

def _safe_rl_image(img_bytes, width, height):
    """Convert raw image bytes to a ReportLab Image safely (handles RGBA/WEBP/EXIF/corrupt files)."""
    if not img_bytes:
        return None
    from reportlab.platypus import Image as RLImage
    try:
        from PIL import Image as PILImage, ImageOps
        im = PILImage.open(io.BytesIO(img_bytes))
        im = ImageOps.exif_transpose(im)
        if im.mode in ("RGBA", "LA") or (im.mode == "P" and "transparency" in im.info):
            bg = PILImage.new("RGB", im.size, (255, 255, 255))
            rgba = im.convert("RGBA")
            bg.paste(rgba, mask=rgba.split()[3])
            im = bg
        elif im.mode != "RGB":
            im = im.convert("RGB")
        out = io.BytesIO()
        im.save(out, format="JPEG", quality=88)
        out.seek(0)
        return RLImage(out, width=width, height=height, kind="proportional")
    except Exception:
        try:
            return RLImage(io.BytesIO(img_bytes), width=width, height=height, kind="proportional")
        except Exception:
            return None

def _batch_student_attendance_summary(students, from_dt, to_dt):
    """Compute per-student day-based attendance summary in one pass per section
    using existing attendance keys only, matching compute_student_report()."""
    by_sec = {}
    for s in students:
        by_sec.setdefault(s.get("section", ""), []).append(s)
    summaries = {}
    for sec, sec_students in by_sec.items():
        prefix = f"attendance/{safe(sec)}_"
        keys = set(db_list_keys(prefix))
        # Map date -> {"FN": key, "AN": key} within [from_dt, to_dt]
        by_date = {}
        pat = re.compile(rf"^{re.escape(prefix)}(\d{{4}}-\d{{2}}-\d{{2}})_(FN|AN)\.json$")
        for k in keys:
            m = pat.match(k)
            if not m:
                continue
            dt_s, sess_s = m.group(1), m.group(2)
            if from_dt <= dt_s <= to_dt:
                by_date.setdefault(dt_s, {})[sess_s] = k

        tally = {s["id"]: {"days_present": 0, "days_total": 0} for s in sec_students}
        working_days = 0
        for dt_s in sorted(by_date.keys())[:366]:
            day_keys = by_date[dt_s]
            fn_data = db_get(day_keys["FN"], {}) if "FN" in day_keys else {}
            an_data = db_get(day_keys["AN"], {}) if "AN" in day_keys else {}
            if not isinstance(fn_data, dict):
                fn_data = {}
            if not isinstance(an_data, dict):
                an_data = {}
            if not fn_data and not an_data:
                continue
            # Only count working day per student if at least one student in sec had P/A,
            # matching compute_student_report's per-student working_days check.
            for s in sec_students:
                sid = s["id"]
                fv = fn_data.get(sid)
                av = an_data.get(sid)
                if fv not in ("P", "A") and av not in ("P", "A"):
                    continue
                t = tally[sid]
                t.setdefault("working_days", 0)
                t["working_days"] += 1
                t["days_total"] += 1
                if fv == "P" and av == "P":
                    t["days_present"] += 1

        for s in sec_students:
            sid = s["id"]
            t = tally[sid]
            dtot = t["days_total"]
            dp = t["days_present"]
            summaries[sid] = {
                "from": from_dt,
                "to": to_dt,
                "working_days": t.get("working_days", 0),
                "days_present": dp,
                "days_total": dtot,
                "day_pct": round(dp / dtot * 100, 1) if dtot else None,
            }
    return summaries

def _build_biodata_pdf_response(students, scope_label, from_dt, to_dt):
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.units import mm
    from reportlab.lib import colors
    from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer, PageBreak
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.lib.enums import TA_CENTER

    cfg = get_config()
    fields = get_profile_fields()
    profiles = load_json(PROFILES_FILE, {})
    att_summaries = _batch_student_attendance_summary(students, from_dt, to_dt)

    # Index all student photo keys once instead of querying per student
    photo_key_by_sid = {}
    for pk in blob_list("student_photos/"):
        # key format: student_photos/{sid}.{ext}
        rest = pk[len("student_photos/"):]
        sid_part = rest.split(".", 1)[0]
        if sid_part and sid_part not in photo_key_by_sid:
            photo_key_by_sid[sid_part] = pk

    NAVY = colors.HexColor("#16213E")
    GOLD = colors.HexColor("#C9A24B")
    GREY = colors.HexColor("#6B7280")
    BORDER = colors.HexColor("#E3E1DA")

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
        got = blob_get(ll[0])
        if got:
            logo_left_bytes = got[0]
    lr = blob_list("logos/logo_right.")
    if lr:
        got = blob_get(lr[0])
        if got:
            logo_right_bytes = got[0]

    def val_paragraph(v):
        txt = _pdf_text(v)
        return Paragraph(txt, val_style) if txt else Paragraph("Not provided", empty_style)

    story = []
    for idx, s in enumerate(students):
        prof = profiles.get(s["id"], {})
        if not isinstance(prof, dict):
            prof = {}

        # ── letterhead ──
        logo_l = _safe_rl_image(logo_left_bytes, 15 * mm, 15 * mm) or Paragraph("", sub_style)
        logo_r = _safe_rl_image(logo_right_bytes, 15 * mm, 15 * mm) or Paragraph("", sub_style)
        college_title = _pdf_text(cfg.get("college_name", "HINDUSTHAN INSTITUTE OF TECHNOLOGY")).upper()
        title_block = [Paragraph(college_title, college_style),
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
        name_val = find_profile_value(prof, ID_CARD_FIELD_CANDIDATES["name"]) or s.get("name", "")
        id_block = [Paragraph(_pdf_text(name_val), name_style),
                    Paragraph(f"Register No: {_pdf_text(s.get('roll', ''))}", roll_style),
                    Paragraph(_pdf_text(s.get("section", "")), tag_style)]
        photo_flowable = None
        pk = photo_key_by_sid.get(s["id"])
        if pk:
            got = blob_get(pk)
            if got:
                photo_flowable = _safe_rl_image(got[0], 28 * mm, 35 * mm)
        if photo_flowable is None:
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
            addr_fields = [f for f in gfields if f.get("kind") == "addr20"]
            other_fields = [f for f in gfields if f.get("kind") != "addr20"]
            story.append(Paragraph(_pdf_text(g).upper(), group_h_style))
            if other_fields:
                rows = []
                for i in range(0, len(other_fields), 2):
                    pair = other_fields[i:i + 2]
                    row = []
                    for f in pair:
                        row.append(Paragraph(_pdf_text(f.get("label", "")), label_style))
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
                lines = [_pdf_text(prof.get(f["key"])) for f in addr_fields if _pdf_text(prof.get(f["key"]))]
                story.append(Paragraph(", ".join(lines) if lines else "Not provided", addr_style if lines else empty_style))
            story.append(Spacer(1, 1))

        # ── attendance summary — deliberately near the bottom, after everything else ──
        rpt = att_summaries.get(s["id"])
        story.append(Paragraph("ATTENDANCE SUMMARY", group_h_style))
        if rpt and rpt.get("working_days"):
            pct = rpt["day_pct"] or 0
            pct_color = "#1E7A52" if pct >= 75 else "#B23A48"
            att_row = [[
                Paragraph(f"<b>{rpt['days_total']}</b><br/><font size=8 color='#6B7280'>TOTAL DAYS</font>", val_style),
                Paragraph(f"<b>{rpt['days_present']}</b><br/><font size=8 color='#6B7280'>PRESENT</font>", val_style),
                Paragraph(f"<b><font color='{pct_color}'>{rpt['day_pct']}%</font></b><br/><font size=8 color='#6B7280'>ATTENDANCE</font>", val_style),
                Paragraph(f"<b>{_pdf_text(rpt['from'])} to {_pdf_text(rpt['to'])}</b><br/><font size=8 color='#6B7280'>AS ON DATE</font>", val_style),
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
    fname = f"HIT_Biodata_{safe(scope_label)}.pdf"
    return send_file(buf, mimetype="application/pdf", as_attachment=True, download_name=fname)

def _resolve_pdf_dates():
    to_dt = request.args.get("to", "").strip() or today()
    try:
        to_parsed = datetime.date.fromisoformat(to_dt)
    except ValueError:
        to_dt = today()
        to_parsed = datetime.date.fromisoformat(to_dt)
    from_dt = request.args.get("from", "").strip()
    if from_dt:
        try:
            datetime.date.fromisoformat(from_dt)
        except ValueError:
            from_dt = ""
    if not from_dt:
        from_dt = (to_parsed - datetime.timedelta(days=180)).isoformat()
    return from_dt, to_dt

@app.route("/api/student-profile/biodata/pdf")
@login_required
def profile_biodata_single_pdf():
    roll = request.args.get("roll", "").strip()
    if not roll:
        return jsonify({"error": "Enter a register number."}), 400
    students = load_json(STUDENTS_FILE, [])
    match = next((s for s in students if str(s.get("roll", "")).strip().lower() == roll.lower()), None)
    if not match:
        return jsonify({"error": f"No student found with register number '{roll}'."}), 404
    from_dt, to_dt = _resolve_pdf_dates()
    return _build_biodata_pdf_response([match], match.get("roll") or roll, from_dt, to_dt)

@app.route("/api/student-profile/biodata/bulk-pdf")
@admin_required
def profile_biodata_bulk_pdf():
    """One combined PDF — every student in a section (or a whole branch) laid
    out exactly like the single-student biodata report, one A4 page each,
    ready to print or archive. Reflects whatever fields are currently
    configured in Manage Fields, and whatever data is filled in."""
    section = request.args.get("section", "").strip()
    branch = request.args.get("branch", "").strip()
    if not section and not branch:
        return jsonify({"error": "Provide a section or a branch."}), 400

    students = load_json(STUDENTS_FILE, [])
    if section:
        students = [s for s in students if s.get("section") == section]
        scope_label = section
    else:
        students = [s for s in students if section_branch(s.get("section", "")) == branch]
        scope_label = branch
    if not students:
        return jsonify({"error": f"No students found for '{scope_label}'."}), 404
    students.sort(key=lambda s: (s.get("section", ""), s.get("roll", "")))

    from_dt, to_dt = _resolve_pdf_dates()
    return _build_biodata_pdf_response(students, scope_label, from_dt, to_dt)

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
# STAFF DATABASE
# ══════════════════════════════════════════════════════════════════════════════
def _staff_photo_key(sid):
    return f"staff_photos/{safe(sid)}"

def _has_staff_photo(sid):
    return blob_get(_staff_photo_key(sid)) is not None

def get_staff_list():
    staff = load_json(STAFF_FILE, [])
    return staff if isinstance(staff, list) else []

def save_staff_list(staff):
    save_json(STAFF_FILE, staff)

@app.route("/api/staff", methods=["GET"])
@login_required
def api_staff_list():
    dept = request.args.get("dept", "").strip()
    q = request.args.get("q", "").strip().lower()
    staff = get_staff_list()
    photo_keys = set(blob_list("staff_photos/"))
    out = []
    for s in staff:
        if dept and dept != "ALL" and s.get("department", "") != dept:
            continue
        if q:
            hay = f"{s.get('staff_code','')} {s.get('name','')} {s.get('department','')} {s.get('designation','')} {' '.join(s.get('subjects',[]))}".lower()
            if q not in hay:
                continue
        item = dict(s)
        item["has_photo"] = _staff_photo_key(s["id"]) in photo_keys
        out.append(item)
    out.sort(key=lambda x: (x.get("department", ""), x.get("name", "")))
    return jsonify(out)

@app.route("/api/staff", methods=["POST"])
@login_required
def api_staff_save():
    d = request.json or {}
    name = (d.get("name") or "").strip()
    staff_code = (d.get("staff_code") or "").strip().upper()
    if not name or not staff_code:
        return jsonify({"error": "Staff Code and Name are required"}), 400

    staff = get_staff_list()
    sid = (d.get("id") or "").strip()

    # Check duplicate staff_code
    for s in staff:
        if s.get("staff_code", "").upper() == staff_code and s.get("id") != sid:
            return jsonify({"error": f"Staff Code '{staff_code}' already exists"}), 400

    subjects_raw = d.get("subjects", [])
    if isinstance(subjects_raw, str):
        subjects = [x.strip() for x in subjects_raw.split(",") if x.strip()]
    elif isinstance(subjects_raw, list):
        subjects = [str(x).strip() for x in subjects_raw if str(x).strip()]
    else:
        subjects = []

    rec = {
        "id": sid or f"stf_{uuid.uuid4().hex[:8]}",
        "staff_code": staff_code,
        "name": name,
        "department": (d.get("department") or "").strip(),
        "designation": (d.get("designation") or "Assistant Professor").strip(),
        "qualification": (d.get("qualification") or "").strip(),
        "email": (d.get("email") or "").strip(),
        "phone": (d.get("phone") or "").strip(),
        "joining_date": (d.get("joining_date") or "").strip(),
        "advisor_section": (d.get("advisor_section") or "").strip(),
        "subjects": subjects,
        "status": (d.get("status") or "Active").strip(),
    }

    idx = next((i for i, s in enumerate(staff) if s.get("id") == rec["id"]), None)
    if idx is not None:
        staff[idx] = rec
    else:
        staff.append(rec)
    save_staff_list(staff)
    background_backup("staff_save")
    return jsonify({"ok": True, "staff": rec})

@app.route("/api/staff/<sid>", methods=["DELETE"])
@login_required
def api_staff_delete(sid):
    cfg = get_config()
    if cfg.get("remove_locked") and session.get("role") != "admin":
        return jsonify({"error": "Delete is locked by Admin"}), 403
    staff = get_staff_list()
    new_staff = [s for s in staff if s.get("id") != sid]
    if len(new_staff) == len(staff):
        return jsonify({"error": "Staff not found"}), 404
    save_staff_list(new_staff)
    blob_delete_prefix(_staff_photo_key(sid))
    background_backup("staff_delete")
    return jsonify({"ok": True})

@app.route("/api/staff/<sid>/photo", methods=["POST"])
@login_required
def api_staff_photo_upload(sid):
    f = request.files.get("file")
    if not f or not f.filename:
        return jsonify({"error": "No file"}), 400
    ext = Path(f.filename).suffix.lower()
    if ext not in (".jpg", ".jpeg", ".png", ".webp"):
        return jsonify({"error": "Only JPG, PNG, WEBP allowed"}), 400
    data = f.read()
    if len(data) > 2 * 1024 * 1024:
        return jsonify({"error": "Photo must be under 2 MB"}), 400
    ctype = {".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png", ".webp": "image/webp"}[ext]
    blob_set(_staff_photo_key(sid), data, ctype)
    return jsonify({"ok": True})

@app.route("/api/staff/<sid>/photo")
@login_required
def api_staff_photo_serve(sid):
    got = blob_get(_staff_photo_key(sid))
    if not got:
        return ("", 404)
    return Response(got[0], mimetype=got[1], headers={"Cache-Control": "no-store"})

@app.route("/api/staff/<sid>/photo", methods=["DELETE"])
@login_required
def api_staff_photo_delete(sid):
    blob_delete_prefix(_staff_photo_key(sid))
    return jsonify({"ok": True})

@app.route("/api/staff/template")
@login_required
def api_staff_template():
    import openpyxl
    from openpyxl.styles import Font, PatternFill
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Staff_Template"
    headers = ["Staff Code", "Name", "Department", "Designation", "Qualification", "Email", "Phone", "Joining Date (YYYY-MM-DD)", "Advisor Section", "Handling Subjects (comma separated)", "Status"]
    ws.append(headers)
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="16213E")
    ws.append(["HIT-CSE-01", "Dr. A. Kumar", "CSE", "Professor", "M.E., Ph.D.", "kumar@hit.edu.in", "9876543210", "2020-06-15", "CSE-A", "CS3401, CS3452", "Active"])
    for i, w in enumerate([16, 24, 14, 22, 18, 26, 15, 22, 16, 32, 12], 1):
        ws.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w
    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", as_attachment=True, download_name="HIT_Staff_Template.xlsx")

@app.route("/api/staff/import", methods=["POST"])
@login_required
def api_staff_import():
    import openpyxl
    f = request.files.get("file")
    if not f:
        return jsonify({"error": "No file uploaded"}), 400
    try:
        wb = openpyxl.load_workbook(f, data_only=True)
    except Exception as e:
        return jsonify({"error": f"Invalid Excel file: {e}"}), 400
    ws = wb.active
    rows = list(ws.iter_rows(values_only=True))
    if len(rows) < 2:
        return jsonify({"error": "Excel has no data rows"}), 400

    staff = get_staff_list()
    by_code = {s.get("staff_code", "").upper(): s for s in staff}
    added, updated = 0, 0
    for row in rows[1:]:
        if not row or not row[0] or not row[1]:
            continue
        code = str(row[0]).strip().upper()
        name = str(row[1]).strip()
        if not code or not name:
            continue
        def _col(idx, default=""):
            v = row[idx] if len(row) > idx and row[idx] is not None else default
            if isinstance(v, (datetime.date, datetime.datetime)):
                return v.strftime("%Y-%m-%d")
            return str(v).strip()
        subs_str = _col(9)
        subs = [x.strip() for x in subs_str.split(",") if x.strip()] if subs_str else []
        existing = by_code.get(code)
        rec = {
            "id": existing["id"] if existing else f"stf_{uuid.uuid4().hex[:8]}",
            "staff_code": code,
            "name": name,
            "department": _col(2),
            "designation": _col(3, "Assistant Professor") or "Assistant Professor",
            "qualification": _col(4),
            "email": _col(5),
            "phone": _col(6),
            "joining_date": _col(7),
            "advisor_section": _col(8),
            "subjects": subs,
            "status": _col(10, "Active") or "Active",
        }
        if existing:
            idx = staff.index(existing)
            staff[idx] = rec
            by_code[code] = rec
            updated += 1
        else:
            staff.append(rec)
            by_code[code] = rec
            added += 1
    save_staff_list(staff)
    background_backup("staff_import")
    return jsonify({"ok": True, "added": added, "updated": updated, "total": len(staff)})

@app.route("/api/staff/export")
@login_required
def api_staff_export():
    import openpyxl
    from openpyxl.styles import Font, PatternFill
    dept = request.args.get("dept", "").strip()
    staff = get_staff_list()
    if dept and dept != "ALL":
        staff = [s for s in staff if s.get("department") == dept]
    staff.sort(key=lambda x: (x.get("department", ""), x.get("name", "")))
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Staff_Directory"
    headers = ["Staff Code", "Name", "Department", "Designation", "Qualification", "Email", "Phone", "Joining Date", "Advisor Section", "Handling Subjects", "Status"]
    ws.append(headers)
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="16213E")
    for s in staff:
        ws.append([
            s.get("staff_code",""), s.get("name",""), s.get("department",""),
            s.get("designation",""), s.get("qualification",""), s.get("email",""),
            s.get("phone",""), s.get("joining_date",""), s.get("advisor_section",""),
            ", ".join(s.get("subjects",[])), s.get("status","Active")
        ])
    for i, w in enumerate([16, 24, 14, 22, 18, 26, 15, 14, 16, 30, 12], 1):
        ws.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w
    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", as_attachment=True, download_name="HIT_Staff_Directory.xlsx")


# ══════════════════════════════════════════════════════════════════════════════
# TIMETABLE MANAGEMENT
# ══════════════════════════════════════════════════════════════════════════════
TT_DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]
DEFAULT_TT_PERIODS = [
    {"num": 1, "label": "P1", "time": "09:15am - 10:05am", "session": "FN"},
    {"num": 2, "label": "P2", "time": "10:05am - 10:55am", "session": "FN"},
    {"num": 3, "label": "P3", "time": "11:20am - 12:10pm", "session": "FN"},
    {"num": 4, "label": "P4", "time": "12:10pm - 01:00pm", "session": "FN"},
    {"num": 5, "label": "P5", "time": "02:15pm - 03:00pm", "session": "AN"},
    {"num": 6, "label": "P6", "time": "03:00pm - 03:45pm", "session": "AN"},
    {"num": 7, "label": "P7", "time": "03:45pm - 04:30pm", "session": "AN"},
]

def get_timetable():
    tt = load_json(TIMETABLE_FILE, {})
    if not isinstance(tt, dict):
        tt = {}
    if not tt.get("periods"):
        tt["periods"] = DEFAULT_TT_PERIODS
    if "schedules" not in tt or not isinstance(tt["schedules"], dict):
        tt["schedules"] = {}
    if "meta" not in tt or not isinstance(tt["meta"], dict):
        tt["meta"] = {}
    return tt

def save_timetable(tt):
    save_json(TIMETABLE_FILE, tt)

@app.route("/api/timetable")
@login_required
def api_timetable_get():
    tt = get_timetable()
    cfg = get_config()
    section = request.args.get("section", "").strip()
    schedules = tt["schedules"]
    meta = tt.get("meta", {})
    if section:
        schedules = {section: schedules.get(section, {})}
        meta = {section: meta.get(section, {})}
    depts = sorted({
        *(s.get("department", "").strip() for s in get_staff_list() if s.get("department")),
        *(m.get("department", "").strip() for m in tt.get("meta", {}).values() if isinstance(m, dict) and m.get("department")),
    })
    return jsonify({
        "days": TT_DAYS,
        "periods": tt["periods"],
        "schedules": schedules,
        "meta": meta,
        "sections": get_sections(),
        "departments": depts,
        "college_name": cfg.get("college_name", "Hindusthan Institute of Technology"),
        "department_name": cfg.get("department_name", ""),
        "academic_year": (tt.get("term_meta") or {}).get("academic_year") or cfg.get("academic_year", ""),
        "semester": (tt.get("term_meta") or {}).get("semester") or cfg.get("semester", ""),
    })

@app.route("/api/timetable/meta", methods=["POST"])
@login_required
def api_timetable_meta():
    d = request.json or {}
    section = (d.get("section") or "").strip()
    if not section:
        return jsonify({"error": "Section is required"}), 400
    tt = get_timetable()
    m = tt["meta"].setdefault(section, {})
    for k in ("room", "wef", "advisor1", "advisor2", "academic_year", "semester", "department"):
        if k in d:
            m[k] = str(d[k] or "").strip()
    if "subjects" in d and isinstance(d["subjects"], list):
        m["subjects"] = d["subjects"]
    save_timetable(tt)
    return jsonify({"ok": True, "meta": m})

@app.route("/api/timetable/periods", methods=["POST"])
@login_required
def api_timetable_periods():
    d = request.json or {}
    periods = d.get("periods")
    if not isinstance(periods, list) or not periods:
        return jsonify({"error": "Invalid periods list"}), 400
    clean = []
    for i, p in enumerate(periods, 1):
        clean.append({
            "num": int(p.get("num", i)),
            "label": str(p.get("label") or f"P{i}").strip(),
            "time": str(p.get("time") or "").strip(),
            "session": "AN" if str(p.get("session", "FN")).upper() == "AN" else "FN",
        })
    tt = get_timetable()
    tt["periods"] = clean
    save_timetable(tt)
    return jsonify({"ok": True, "periods": clean})

@app.route("/api/timetable/slot", methods=["POST"])
@login_required
def api_timetable_slot():
    d = request.json or {}
    section = (d.get("section") or "").strip()
    day = (d.get("day") or "").strip()
    period = str(d.get("period") or "").strip()
    if not section or day not in TT_DAYS or not period:
        return jsonify({"error": "Section, valid day, and period are required"}), 400

    tt = get_timetable()
    schedules = tt["schedules"]
    sec_sched = schedules.setdefault(section, {})
    day_sched = sec_sched.setdefault(day, {})

    if d.get("clear"):
        day_sched.pop(period, None)
        save_timetable(tt)
        return jsonify({"ok": True, "slot": None})

    subject_code = (d.get("subject_code") or "").strip()
    subject_name = (d.get("subject_name") or "").strip()
    staff_id = (d.get("staff_id") or "").strip()
    staff_name = (d.get("staff_name") or "").strip()
    staff2_id = (d.get("staff2_id") or "").strip()
    staff2_name = (d.get("staff2_name") or "").strip()
    slot_type = (d.get("slot_type") or "Theory").strip()
    room = (d.get("room") or "").strip()
    force = bool(d.get("force"))

    if not subject_code and not subject_name:
        return jsonify({"error": "Subject is required (or use Clear)"}), 400

    # Resolve staff_name if staff_id given
    staff_map = {st.get("id"): st.get("name", "") for st in get_staff_list()}
    if staff_id and not staff_name:
        staff_name = staff_map.get(staff_id, "")
    if staff2_id and not staff2_name:
        staff2_name = staff_map.get(staff2_id, "")

    # Conflict check across all other sections on the same day + period
    conflicts = []
    for other_sec, other_days in schedules.items():
        if other_sec == section:
            continue
        other_slot = (other_days.get(day) or {}).get(period)
        if not other_slot:
            continue
        other_staff = {other_slot.get("staff_id"), other_slot.get("staff2_id")} - {"", None}
        if staff_id and staff_id in other_staff:
            conflicts.append(f"Staff '{staff_name or staff_id}' is already assigned to {other_sec} ({other_slot.get('subject_code') or other_slot.get('subject_name')})")
        if staff2_id and staff2_id in other_staff:
            conflicts.append(f"Staff '{staff2_name or staff2_id}' is already assigned to {other_sec} ({other_slot.get('subject_code') or other_slot.get('subject_name')})")
        if room and other_slot.get("room") and other_slot.get("room").strip().lower() == room.lower():
            conflicts.append(f"Room '{room}' is already booked by {other_sec}")

    if conflicts and not force:
        return jsonify({"error": "Schedule conflict detected", "conflicts": conflicts}), 409

    slot = {
        "subject_code": subject_code,
        "subject_name": subject_name,
        "staff_id": staff_id,
        "staff_name": staff_name,
        "staff2_id": staff2_id,
        "staff2_name": staff2_name,
        "slot_type": slot_type,
        "room": room,
    }
    day_sched[period] = slot
    save_timetable(tt)
    background_backup("timetable_slot")
    return jsonify({"ok": True, "slot": slot})

@app.route("/api/timetable/copy", methods=["POST"])
@login_required
def api_timetable_copy():
    d = request.json or {}
    from_sec = (d.get("from_section") or "").strip()
    to_sec = (d.get("to_section") or "").strip()
    if not from_sec or not to_sec or from_sec == to_sec:
        return jsonify({"error": "Choose two different sections"}), 400
    tt = get_timetable()
    src = tt["schedules"].get(from_sec)
    if not src:
        return jsonify({"error": f"No timetable found for {from_sec}"}), 404
    tt["schedules"][to_sec] = json.loads(json.dumps(src))
    save_timetable(tt)
    return jsonify({"ok": True})

@app.route("/api/timetable/staff/<staff_id>")
@login_required
def api_timetable_staff(staff_id):
    tt = get_timetable()
    grid = {day: {} for day in TT_DAYS}
    total_hours = 0
    for sec, days in tt["schedules"].items():
        for day, periods in days.items():
            if day not in grid:
                continue
            for pnum, slot in periods.items():
                if slot.get("staff_id") == staff_id or slot.get("staff2_id") == staff_id:
                    grid[day][pnum] = {
                        "section": sec,
                        "subject_code": slot.get("subject_code", ""),
                        "subject_name": slot.get("subject_name", ""),
                        "slot_type": slot.get("slot_type", "Theory"),
                        "room": slot.get("room", ""),
                    }
                    total_hours += 1
    return jsonify({
        "days": TT_DAYS,
        "periods": tt["periods"],
        "schedule": grid,
        "total_hours": total_hours,
    })

@app.route("/api/timetable/export")
@login_required
def api_timetable_export():
    import openpyxl
    from openpyxl.styles import Font, PatternFill, Alignment
    tt = get_timetable()
    periods = tt["periods"]
    section = request.args.get("section", "").strip()
    staff_id = request.args.get("staff_id", "").strip()

    wb = openpyxl.Workbook()
    ws = wb.active
    fill_hdr = PatternFill("solid", fgColor="16213E")
    font_hdr = Font(bold=True, color="FFFFFF")

    if staff_id:
        staff_name = staff_id
        for st in get_staff_list():
            if st.get("id") == staff_id:
                staff_name = f"{st.get('name')} ({st.get('staff_code')})"
                break
        ws.title = "Staff_Timetable"
        ws.append([f"Staff Timetable — {staff_name}"])
        ws[1][0].font = Font(bold=True, size=13, color="16213E")
        ws.append(["Day"] + [f"{p['label']} ({p['time']})" for p in periods])
        for cell in ws[2]:
            cell.font = font_hdr; cell.fill = fill_hdr; cell.alignment = Alignment(horizontal="center")
        for day in TT_DAYS:
            row = [day]
            for p in periods:
                pnum = str(p["num"])
                found = ""
                for sec, days in tt["schedules"].items():
                    slot = (days.get(day) or {}).get(pnum)
                    if slot and (slot.get("staff_id") == staff_id or slot.get("staff2_id") == staff_id):
                        found = f"{sec}\n{slot.get('subject_code') or slot.get('subject_name')}" + (f"\n[{slot['room']}]" if slot.get("room") else "")
                        break
                row.append(found or "—")
            ws.append(row)
        fname = f"HIT_Staff_Timetable_{safe(staff_id)}.xlsx"
    else:
        secs = [section] if section else get_sections()
        for idx, sec in enumerate(secs):
            s_ws = ws if idx == 0 else wb.create_sheet()
            s_ws.title = safe(sec)[:31] or f"Sec_{idx+1}"
            s_ws.append([f"Timetable — {sec}"])
            s_ws[1][0].font = Font(bold=True, size=13, color="16213E")
            s_ws.append(["Day"] + [f"{p['label']} ({p['time']})" for p in periods])
            for cell in s_ws[2]:
                cell.font = font_hdr; cell.fill = fill_hdr; cell.alignment = Alignment(horizontal="center")
            sec_sched = tt["schedules"].get(sec, {})
            for day in TT_DAYS:
                row = [day]
                day_sched = sec_sched.get(day, {})
                for p in periods:
                    slot = day_sched.get(str(p["num"]))
                    if slot:
                        txt = f"{slot.get('subject_code') or slot.get('subject_name')}"
                        if slot.get("staff_name"):
                            txt += f"\n{slot['staff_name']}"
                        if slot.get("room"):
                            txt += f"\n[{slot['room']}]"
                        row.append(txt)
                    else:
                        row.append("—")
                s_ws.append(row)
        fname = f"HIT_Timetable_{safe(section) if section else 'All'}.xlsx"

    for sheet in wb.worksheets:
        sheet.column_dimensions["A"].width = 14
        for i in range(2, len(periods) + 2):
            sheet.column_dimensions[openpyxl.utils.get_column_letter(i)].width = 22
        for r in range(3, sheet.max_row + 1):
            sheet.row_dimensions[r].height = 44
            for c in range(2, len(periods) + 2):
                sheet.cell(r, c).alignment = Alignment(wrap_text=True, horizontal="center", vertical="center")

    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", as_attachment=True, download_name=fname)


def _norm_staff_key(name):
    return re.sub(r"[^a-z0-9]", "", (name or "").lower())

def _parse_faculty_entry(raw):
    """Split 'Dr. D. Pradeek / S & H' into ('Dr. D. Pradeek', 'S & H')."""
    txt = re.sub(r"\s+", " ", (raw or "").strip())
    if not txt:
        return "", ""
    parts = [p.strip() for p in re.split(r"/+", txt) if p.strip()]
    name = parts[0] if parts else txt
    dept = parts[1].replace(" ", "") if len(parts) > 1 else ""
    if dept == "S&H":
        dept = "S&H"
    elif dept == "AI&DS":
        dept = "AI&DS"
    return name, dept

def _ensure_staff(staff_list, by_norm, raw_faculty, advisor_sec="", subj_code=""):
    name, dept = _parse_faculty_entry(raw_faculty)
    if not name:
        return None
    nk = _norm_staff_key(name)
    st = by_norm.get(nk)
    if not st:
        idx = len(staff_list) + 1
        st = {
            "id": f"stf_{uuid.uuid4().hex[:8]}",
            "staff_code": f"HIT-{(dept or 'STF').upper()[:4]}-{idx:03d}",
            "name": name,
            "department": dept,
            "designation": "Assistant Professor",
            "qualification": "",
            "email": "",
            "phone": "",
            "joining_date": "",
            "advisor_section": advisor_sec,
            "subjects": [subj_code] if subj_code else [],
            "status": "Active",
        }
        staff_list.append(st)
        by_norm[nk] = st
    else:
        if dept and not st.get("department"):
            st["department"] = dept
        if advisor_sec and not st.get("advisor_section"):
            st["advisor_section"] = advisor_sec
        if subj_code and subj_code not in st.get("subjects", []):
            st.setdefault("subjects", []).append(subj_code)
    return st

def _map_hit_section(raw_class):
    txt = re.sub(r"\s+", " ", (raw_class or "").strip())
    txt = re.sub(r"^(I|II|III|IV)\s+Year\s+", "", txt, flags=re.I).strip()
    m = re.match(r"^([A-Za-z&]+)\s+([A-Za-z])$", txt)
    if m:
        return f"{m.group(1).upper()}-{m.group(2).upper()}"
    return txt.upper() if txt else ""

def _clean_cell_code(txt):
    t = re.sub(r"[\u2190-\u21ff\uf0df\uf0e0<>\-–—\s]+", " ", (txt or "")).strip()
    # Keep slash for combined labs like 26PH101/26CY101
    t = re.sub(r"\s*/\s*", "/", t)
    return t

_DAY_ALIAS_MAP = {
    "mon": "Monday", "monday": "Monday",
    "tue": "Tuesday", "tues": "Tuesday", "tuesday": "Tuesday",
    "wed": "Wednesday", "weds": "Wednesday", "wednesday": "Wednesday",
    "thu": "Thursday", "thur": "Thursday", "thurs": "Thursday", "thursday": "Thursday",
    "fri": "Friday", "friday": "Friday",
    "sat": "Saturday", "saturday": "Saturday",
}
_ROMAN_PERIOD_MAP = {"I": "1", "II": "2", "III": "3", "IV": "4", "V": "5", "VI": "6", "VII": "7"}

def _canon_tt_day(raw):
    txt = re.sub(r"[^a-z]+", " ", (raw or "").lower()).strip()
    if not txt:
        return ""
    for tok in txt.split():
        if tok in _DAY_ALIAS_MAP:
            return _DAY_ALIAS_MAP[tok]
    return ""

def _is_continuation_cell(val):
    if val is None:
        return True
    s = str(val).strip()
    if not s:
        return False
    # Purely arrow/dash/marker continuation cells (e.g. "--->", "<- ->", "→")
    stripped = re.sub(r"[\u2190-\u21ff\uf0df\uf0e0<>\-–—=\s\.]+", "", s)
    return stripped == ""

def _extract_period_num_from_hdr(cell_txt):
    s = str(cell_txt or "").strip()
    if not s:
        return ""
    low = s.lower()
    if "break" in low or "lunch" in low:
        return ""
    # Strip time strings like 09:15am - 10:05am or 9.15-10.05 before checking digits
    no_time = re.sub(r"\d{1,2}\s*[:.]\s*\d{2}(?:\s*(?:am|pm))?", " ", s, flags=re.I)
    m = re.search(r"(?:^|[^a-z0-9])p\s*([1-7])(?:[^0-9]|$)", no_time, flags=re.I)
    if m:
        return m.group(1)
    m2 = re.search(r"\b([1-7])\b", no_time)
    if m2:
        return m2.group(1)
    for tok in re.findall(r"[A-Za-z]+", no_time):
        u = tok.upper()
        if u in _ROMAN_PERIOD_MAP:
            return _ROMAN_PERIOD_MAP[u]
    return ""

def _row_text_lower(row):
    return " ".join(re.sub(r"\s+", " ", str(c or "")).strip() for c in (row or [])).lower()

def _is_grid_header_row(row):
    joined = _row_text_lower(row)
    if not joined:
        return False
    has_label = any(k in joined for k in ("hour", "period", "day", "break", "lunch", "9:15", "9.15", "09:15", "09.15"))
    p_hits = sum(1 for c in row if _extract_period_num_from_hdr(c))
    return p_hits >= 4 or (has_label and p_hits >= 2)

def _is_sub_header_row(row):
    joined = _row_text_lower(row)
    if not joined:
        return False
    has_sub = any(k in joined for k in ("sub.", "sub ", "subject", "course", "code", "division"))
    has_fac = any(k in joined for k in ("faculty", "staff", "incharge", "instructor", "curriculam", "curriculum", "title"))
    return has_sub and has_fac

def _classify_and_split_tables(tables):
    grid_tbl, sub_tbl = None, None
    for tbl in tables or []:
        if not tbl:
            continue
        day_indices = [i for i, r in enumerate(tbl) if any(_canon_tt_day(c) for c in (r or [])[:2])]
        sub_hdr_idx = next((i for i, r in enumerate(tbl) if _is_sub_header_row(r)), None)
        if sub_hdr_idx is None:
            sub_hdr_idx = next((i for i, r in enumerate(tbl) if any(k in _row_text_lower(r) for k in ("theory", "practical", "class advisor 1"))), None)

        if day_indices and grid_tbl is None:
            first_day = day_indices[0]
            last_day = day_indices[-1]
            # Find closest header row above first_day
            hdr_start = max(0, first_day - 2)
            for hi in range(first_day - 1, -1, -1):
                if _is_grid_header_row(tbl[hi]):
                    hdr_start = hi
                    break
            grid_tbl = tbl[hdr_start : last_day + 1]

        if sub_hdr_idx is not None and sub_tbl is None:
            # If sub_hdr_idx is below the grid inside the same combined table, slice from sub_hdr_idx
            start_idx = sub_hdr_idx
            if day_indices and sub_hdr_idx <= day_indices[-1]:
                # Keep from sub_hdr_idx only if it's genuinely the subject table
                start_idx = sub_hdr_idx
            sub_tbl = tbl[start_idx:]

        if grid_tbl is None:
            flat = " ".join(_row_text_lower(r) for r in tbl[:6])
            if "monday" in flat or "hour" in flat:
                grid_tbl = tbl
        if sub_tbl is None:
            flat = " ".join(_row_text_lower(r) for r in tbl)
            if ("sub" in flat or "course" in flat) and ("faculty" in flat or "curriculam" in flat or "curriculum" in flat or "incharge" in flat):
                sub_tbl = tbl
    return grid_tbl, sub_tbl

def _group_words_into_lines(words, y_tol=4.0):
    if not words:
        return []
    sorted_w = sorted(words, key=lambda w: (w["top"], w["x0"]))
    lines = []
    cur = [sorted_w[0]]
    cur_top = sorted_w[0]["top"]
    for w in sorted_w[1:]:
        if abs(w["top"] - cur_top) <= y_tol:
            cur.append(w)
        else:
            lines.append(sorted(cur, key=lambda x: x["x0"]))
            cur = [w]
            cur_top = w["top"]
    if cur:
        lines.append(sorted(cur, key=lambda x: x["x0"]))
    return lines

def _parse_tt_grid_from_words(page):
    words = page.extract_words(keep_blank_chars=False, x_tolerance=2, y_tolerance=3) or []
    if not words:
        return None
    lines = _group_words_into_lines(words, y_tol=4.5)
    day_rows = []
    for idx, ln in enumerate(lines):
        # Check first two words of the line for a canonical day
        day = ""
        for w in ln[:2]:
            day = _canon_tt_day(w["text"])
            if day:
                break
        if day:
            day_rows.append((idx, day, ln[0]["top"], max(w["bottom"] for w in ln)))
    if len(day_rows) < 3:
        return None

    first_day_idx, _, first_day_top, _ = day_rows[0]
    # Find the period header line(s) right above the first day row (must have >=4 period/break tokens)
    cand_lines = [ln for ln in lines[:first_day_idx] if 0 < (first_day_top - ln[0]["top"]) <= 85]
    hdr_lines = []
    for ln in reversed(cand_lines):
        hits = sum(1 for w in ln if _extract_period_num_from_hdr(w["text"]) or "break" in w["text"].lower() or "lunch" in w["text"].lower())
        if hits >= 4:
            hdr_lines.append(ln)
            break
    if not hdr_lines:
        hdr_lines = cand_lines[-2:]
    header_words = [w for ln in hdr_lines for w in ln]
    col_anchors = []  # (x_center, label_type) where label_type is '1'..'7' or 'BRK'
    for w in header_words:
        txt = w["text"].strip()
        low = txt.lower()
        xc = (w["x0"] + w["x1"]) / 2.0
        if "break" in low or "lunch" in low:
            col_anchors.append((xc, "BRK"))
            continue
        pnum = _extract_period_num_from_hdr(txt)
        if pnum:
            col_anchors.append((xc, pnum))

    # Deduplicate nearby anchors for the same period/break
    col_anchors.sort(key=lambda a: a[0])
    dedup = []
    seen_p = set()
    for xc, lbl in col_anchors:
        if lbl != "BRK":
            if lbl in seen_p:
                continue
            seen_p.add(lbl)
        elif dedup and dedup[-1][1] == "BRK" and abs(xc - dedup[-1][0]) < 20:
            continue
        dedup.append((xc, lbl))

    period_anchors = [(xc, lbl) for xc, lbl in dedup if lbl != "BRK"]
    if len(period_anchors) < 5:
        return None

    # Day label right edge (left boundary for period 1)
    day_x_end = max(lines[l_idx][0]["x1"] for l_idx, _, _, _ in day_rows)
    all_anchors = dedup
    bounds = []
    for i, (xc, lbl) in enumerate(all_anchors):
        left_x = (day_x_end + 2.0) if i == 0 else (all_anchors[i - 1][0] + xc) / 2.0
        right_x = (page.width - 5) if i == len(all_anchors) - 1 else (xc + all_anchors[i + 1][0]) / 2.0
        if lbl != "BRK":
            bounds.append((lbl, left_x, right_x))

    # Stop y-bound before subject table / advisor footer
    stop_y = page.height
    for ln in lines[day_rows[-1][0] + 1:]:
        ltxt = " ".join(w["text"] for w in ln).lower()
        if any(k in ltxt for k in ("sub.", "subject", "division", "class advisor", "faculty")):
            stop_y = ln[0]["top"] - 2
            break

    avg_h = 26.0
    if len(day_rows) >= 2:
        avg_h = max(14.0, (day_rows[-1][2] - day_rows[0][2]) / max(1, len(day_rows) - 1))

    hdr_row = ["Day / Hour"] + [f"P{lbl}" for lbl, _, _ in bounds]
    synthetic = [hdr_row]
    for di, (l_idx, day_name, d_top, _) in enumerate(day_rows):
        y0 = (d_top - avg_h * 0.45) if di == 0 else ((day_rows[di - 1][2] + d_top) / 2.0)
        y1 = min(stop_y, d_top + avg_h * 0.65) if di == len(day_rows) - 1 else ((d_top + day_rows[di + 1][2]) / 2.0)
        row_words = [w for w in words if y0 <= (w["top"] + w["bottom"]) / 2.0 <= y1 and w["x0"] >= day_x_end - 2]
        cells = [day_name]
        for lbl, lx, rx in bounds:
            # Match by word start x0 when left-aligned or center when centered
            cwords = [w for w in row_words if lx <= w["x0"] < rx or lx <= (w["x0"] + w["x1"]) / 2.0 < rx]
            # Avoid duplicating a word that already matched an earlier column via x0
            cwords = [w for w in cwords if lx <= (w["x0"] + w["x1"]) / 2.0 < rx or (w["x0"] >= lx and w["x0"] < rx)]
            cwords.sort(key=lambda w: (round(w["top"] / 4), w["x0"]))
            cells.append(" ".join(w["text"] for w in cwords).strip())
        # Deduplicate words that straddled a boundary: keep word in the column containing its x0 if left-aligned
        # Propagate across arrow indicators if present (e.g. <- 26PH101/26CY101 -> or standalone "->")
        for ci in range(1, len(cells)):
            if _is_continuation_cell(cells[ci]) and ci > 1 and cells[ci - 1]:
                cells[ci] = _clean_cell_code(cells[ci - 1])
            elif cells[ci] and ("->" in cells[ci] or "→" in cells[ci] or "\uf0e0" in cells[ci]):
                if ci + 1 < len(cells) and (not _clean_cell_code(cells[ci + 1]) or _is_continuation_cell(cells[ci + 1])):
                    cells[ci + 1] = _clean_cell_code(cells[ci])
        synthetic.append(cells)
    return synthetic

def _parse_sub_table_from_words(page):
    words = page.extract_words(keep_blank_chars=False, x_tolerance=2, y_tolerance=3) or []
    if not words:
        return None
    lines = _group_words_into_lines(words, y_tol=4.0)
    hdr_idx = None
    for idx, ln in enumerate(lines):
        ltxt = " ".join(w["text"] for w in ln).lower()
        if any(k in ltxt for k in ("sub", "course", "code")) and any(k in ltxt for k in ("faculty", "incharge", "staff", "curricul", "title")):
            hdr_idx = idx
            break
    if hdr_idx is None:
        return None
    hdr_ln = lines[hdr_idx]
    # Find column x starts from header line words
    col_starts = []
    for w in hdr_ln:
        t = w["text"].lower()
        if "div" in t:
            col_starts.append(("div", w["x0"]))
        elif "sub" in t or "code" in t or "course" in t:
            if not any(k == "code" for k, _ in col_starts):
                col_starts.append(("code", w["x0"]))
            elif not any(k == "title" for k, _ in col_starts):
                col_starts.append(("title", w["x0"]))
        elif "title" in t or "name" in t:
            if not any(k == "title" for k, _ in col_starts):
                col_starts.append(("title", w["x0"]))
        elif "hour" in t or "hrs" in t or "hr" == t:
            if not any(k == "hrs" for k, _ in col_starts):
                col_starts.append(("hrs", w["x0"]))
        elif "fac" in t or "staff" in t or "incharge" in t:
            if not any(k == "fac" for k, _ in col_starts):
                col_starts.append(("fac", w["x0"]))
    if len(col_starts) < 3:
        return None
    col_starts.sort(key=lambda c: c[1])
    # Build (name, x_min, x_max)
    cols = []
    for i, (cname, cx) in enumerate(col_starts):
        xmin = 0.0 if i == 0 else (cx - 12.0)
        xmax = page.width if i == len(col_starts) - 1 else (col_starts[i + 1][1] - 12.0)
        cols.append((cname, xmin, xmax))

    synthetic = [[c[0] for c in cols]]
    for ln in lines[hdr_idx + 1:]:
        ltxt = " ".join(w["text"] for w in ln)
        low = ltxt.lower()
        if "class advisor 1" in low:
            synthetic.append(["Class Advisor 1", re.sub(r".*?class\s*advisor\s*1\s*[:\-]?\s*", "", ltxt, flags=re.I).strip()])
            continue
        if "advisor 2" in low:
            synthetic.append(["Advisor 2", re.sub(r".*?advisor\s*2\s*[:\-]?\s*", "", ltxt, flags=re.I).strip()])
            continue
        if any(k in low for k in ("hod", "principal", "time table incharge", "dean")):
            break
        row_cells = [""] * len(cols)
        for w in ln:
            for ci, (_, xmin, xmax) in enumerate(cols):
                if xmin <= w["x0"] < xmax:
                    row_cells[ci] = (row_cells[ci] + " " + w["text"]).strip()
                    break
        # Handle wrapped faculty/title continuation line (e.g. 2nd faculty on next line)
        non_empty_idx = [ci for ci, val in enumerate(row_cells) if val]
        if non_empty_idx and len(synthetic) > 1 and all(cols[ci][0] in ("fac", "title") for ci in non_empty_idx):
            prev = synthetic[-1]
            if len(prev) == len(cols):
                for ci in non_empty_idx:
                    sep = "\n" if cols[ci][0] == "fac" else " "
                    prev[ci] = (prev[ci] + sep + row_cells[ci]).strip() if prev[ci] else row_cells[ci]
                continue
        if any(row_cells):
            synthetic.append(row_cells)
    return synthetic

def _extract_advisors_from_text(text):
    adv1, adv2 = "", ""
    m1 = re.search(r"Class\s*Advisor\s*1\s*[:\-]?\s*([^\n\r]+)", text or "", re.I)
    if m1:
        val = re.sub(r"\s*(?:Class\s*)?Advisor\s*2.*$", "", m1.group(1), flags=re.I).strip(" :-\t")
        if val:
            adv1 = val
    m2 = re.search(r"(?:Class\s*)?Advisor\s*2\s*[:\-]?\s*([^\n\r]+)", text or "", re.I)
    if m2:
        val = m2.group(1).strip(" :-\t")
        if val:
            adv2 = val
    return adv1, adv2

@app.route("/api/timetable/import-pdf", methods=["POST"])
@login_required
def api_timetable_import_pdf():
    import pdfplumber
    f = request.files.get("file")
    if not f or not f.filename:
        return jsonify({"error": "No PDF file uploaded"}), 400
    try:
        pdf = pdfplumber.open(f.stream)
    except Exception as e:
        return jsonify({"error": f"Could not read PDF: {e}"}), 400

    tt = get_timetable()
    staff_list = get_staff_list()
    by_norm = {_norm_staff_key(s.get("name", "")): s for s in staff_list}
    sections_list = get_sections()
    imported_sections = []
    total_slots_imported = 0
    total_subjects_imported = 0

    with pdf:
        for page in pdf.pages:
            text = page.extract_text() or ""
            m_cls = re.search(r"Class\s*:\s*([^\n\r]+?)(?:\s+Room\s*No|\n|$)", text, re.I)
            if not m_cls:
                continue
            sec = _map_hit_section(m_cls.group(1))
            if not sec:
                continue
            if sec not in sections_list:
                sections_list.append(sec)

            m_room = re.search(r"Room\s*No\s*:\s*([A-Za-z0-9\-]+)", text, re.I)
            m_wef = re.search(r"w\.e\.f\s*:\s*([0-9./\-]+)", text, re.I)
            room = m_room.group(1).strip() if m_room else ""
            wef = m_wef.group(1).strip() if m_wef else ""

            # Multi-strategy table extraction: default -> relaxed lines -> text strategy -> word coordinates
            grid_tbl, sub_tbl = _classify_and_split_tables(page.extract_tables() or [])
            if grid_tbl is None or sub_tbl is None:
                relaxed = page.extract_tables({
                    "vertical_strategy": "lines",
                    "horizontal_strategy": "lines",
                    "snap_tolerance": 6,
                    "join_tolerance": 6,
                    "intersection_tolerance": 6,
                    "edge_min_length": 3,
                }) or []
                g2, s2 = _classify_and_split_tables(relaxed)
                grid_tbl = grid_tbl or g2
                sub_tbl = sub_tbl or s2
            if grid_tbl is None or sub_tbl is None:
                text_tbls = page.extract_tables({
                    "vertical_strategy": "text",
                    "horizontal_strategy": "text",
                    "snap_tolerance": 5,
                    "intersection_tolerance": 5,
                }) or []
                g3, s3 = _classify_and_split_tables(text_tbls)
                grid_tbl = grid_tbl or g3
                sub_tbl = sub_tbl or s3
            if grid_tbl is None:
                grid_tbl = _parse_tt_grid_from_words(page)
            if sub_tbl is None:
                sub_tbl = _parse_sub_table_from_words(page)

            # 1. Parse Subject-Faculty table first so we can link staff to slots
            sub_meta = []
            faculty_lookup = {}  # (code_upper, division_group) -> [staff_objs]
            advisor1, advisor2 = "", ""
            cur_div = "THEORY"

            def _parse_sub_table_rows(tbl_rows):
                nonlocal advisor1, advisor2, cur_div
                if not tbl_rows:
                    return
                # Detect column indices if a header row is present
                col_map = None
                start_r = 0
                for ri, row in enumerate(tbl_rows):
                    cells_l = [re.sub(r"\s+", " ", str(c or "")).strip().lower() for c in row]
                    joined_l = " ".join(cells_l)
                    if _is_sub_header_row(row) or (len(cells_l) <= 6 and "code" in cells_l and "fac" in joined_l):
                        cm = {}
                        for ci, cl in enumerate(cells_l):
                            if "div" in cl and "div" not in cm:
                                cm["div"] = ci
                            elif ("sub" in cl and "code" in cl or cl in ("code", "course code", "sub. code", "sub code")) and "code" not in cm:
                                cm["code"] = ci
                            elif any(k in cl for k in ("title", "subject name", "subject title", "course name", "name")) and "title" not in cm:
                                cm["title"] = ci
                            elif any(k in cl for k in ("hour", "hrs")) and "hrs" not in cm:
                                cm["hrs"] = ci
                            elif any(k in cl for k in ("faculty", "staff", "incharge", "instructor")) and "fac" not in cm:
                                cm["fac"] = ci
                        if "code" in cm or "fac" in cm:
                            col_map = cm
                            start_r = ri + 1
                            break

                for row in tbl_rows[start_r:]:
                    raw_cells = list(row or [])
                    cells = [re.sub(r"\s+", " ", str(c or "")).strip() for c in raw_cells]
                    joined = " ".join(cells).lower()
                    if "class advisor 1" in joined or "advisor 2" in joined:
                        t_adv1, t_adv2 = _extract_advisors_from_text(text)
                        if "class advisor 1" in joined:
                            a1_idx = next((ci for ci, c in enumerate(cells) if "class advisor 1" in c.lower()), -1)
                            a2_idx = next((ci for ci, c in enumerate(cells) if "advisor 2" in c.lower()), len(cells))
                            seg1 = " ".join(c for c in cells[max(0, a1_idx):a2_idx] if c)
                            val1 = re.sub(r".*?class\s*advisor\s*1\s*[:\-]?\s*", "", seg1, flags=re.I).strip(" :-\t")
                            if t_adv1:
                                val1 = t_adv1
                            if val1:
                                advisor1 = val1
                                _ensure_staff(staff_list, by_norm, advisor1, advisor_sec=sec)
                        if "advisor 2" in joined:
                            a2_idx = next((ci for ci, c in enumerate(cells) if "advisor 2" in c.lower()), -1)
                            seg2 = " ".join(c for c in cells[max(0, a2_idx):] if c)
                            val2 = re.sub(r".*?(?:class\s*)?advisor\s*2\s*[:\-]?\s*", "", seg2, flags=re.I).strip(" :-\t")
                            if t_adv2:
                                val2 = t_adv2
                            if val2:
                                advisor2 = val2
                                _ensure_staff(staff_list, by_norm, advisor2)
                        continue
                    if not any(cells) or _is_sub_header_row(row):
                        continue

                    if col_map:
                        div_txt = cells[col_map["div"]] if "div" in col_map and col_map["div"] < len(cells) else ""
                        code_raw = cells[col_map["code"]] if "code" in col_map and col_map["code"] < len(cells) else ""
                        title = cells[col_map["title"]] if "title" in col_map and col_map["title"] < len(cells) else ""
                        hrs = cells[col_map["hrs"]] if "hrs" in col_map and col_map["hrs"] < len(cells) else ""
                        fac_i = col_map.get("fac")
                        fac_raw = cells[fac_i] if fac_i is not None and fac_i < len(cells) else ""
                        fac_orig = str(raw_cells[fac_i]) if fac_i is not None and fac_i < len(raw_cells) and raw_cells[fac_i] else fac_raw
                    else:
                        # Compact None gaps when no header column map exists
                        div_txt = cells[0] if len(cells) > 0 else ""
                        code_raw = cells[1] if len(cells) > 1 else ""
                        title = cells[2] if len(cells) > 2 else ""
                        hrs = cells[3] if len(cells) > 3 else ""
                        fac_raw = cells[4] if len(cells) > 4 else ""
                        fac_orig = str(raw_cells[4]) if len(raw_cells) > 4 and raw_cells[4] else fac_raw

                    if div_txt:
                        div_u = div_txt.upper()
                        if "THEORY" in div_u: cur_div = "THEORY"
                        elif "PRACTICAL" in div_u: cur_div = "PRACTICAL"
                        elif "TUTORIAL" in div_u: cur_div = "TUTORIAL"
                        elif "GENERAL" in div_u: cur_div = "GENERAL"
                    code = code_raw.replace(" ", "")
                    if not code and title.upper() == "SPORTS":
                        code = "SPORTS"
                    if not code or code.lower() in ("total", "hrs", "hours", "sub.code", "subcode"):
                        continue
                    fac_lines = [ln.strip() for ln in fac_orig.splitlines() if ln.strip()]
                    st_objs = [_ensure_staff(staff_list, by_norm, fl, subj_code=code) for fl in fac_lines]
                    st_objs = [s for s in st_objs if s]
                    sub_meta.append({
                        "division": cur_div.title(),
                        "code": code,
                        "name": title or code,
                        "hours": hrs,
                        "faculty": ", ".join(s["name"] for s in st_objs) or fac_raw,
                    })
                    is_prac = cur_div in ("PRACTICAL",)
                    faculty_lookup[(code.upper(), "PRAC" if is_prac else "THEO")] = (title or code, st_objs, cur_div.title())
                    if (code.upper(), "ANY") not in faculty_lookup:
                        faculty_lookup[(code.upper(), "ANY")] = (title or code, st_objs, cur_div.title())

            _parse_sub_table_rows(sub_tbl)
            if not sub_meta:
                w_sub = _parse_sub_table_from_words(page)
                if w_sub and w_sub is not sub_tbl:
                    _parse_sub_table_rows(w_sub)

            if not advisor1 or not advisor2:
                t_adv1, t_adv2 = _extract_advisors_from_text(text)
                if not advisor1 and t_adv1:
                    advisor1 = t_adv1
                    _ensure_staff(staff_list, by_norm, advisor1, advisor_sec=sec)
                if not advisor2 and t_adv2:
                    advisor2 = t_adv2
                    _ensure_staff(staff_list, by_norm, advisor2)

            # 2. Parse Weekly Grid Table
            def _parse_grid_rows(tbl_rows):
                out_sched = {}
                if not tbl_rows or len(tbl_rows) < 2:
                    return out_sched
                # Locate header row and first day row
                hdr_idx = 0
                day_col = 0
                for ri, r in enumerate(tbl_rows):
                    for ci in range(min(2, len(r or []))):
                        if _canon_tt_day(r[ci]):
                            day_col = ci
                            hdr_idx = max(0, ri - 1)
                            break
                    else:
                        if _is_grid_header_row(r):
                            hdr_idx = ri
                        continue
                    break

                hdr = tbl_rows[hdr_idx]
                period_cols = []
                for ci, cell in enumerate(hdr):
                    if ci <= day_col:
                        continue
                    ct = str(cell or "").lower()
                    if "break" in ct or "lunch" in ct:
                        continue
                    p_hit = _extract_period_num_from_hdr(cell)
                    if not p_hit and hdr_idx + 1 < len(tbl_rows) and len(tbl_rows[hdr_idx + 1]) > ci:
                        if not _canon_tt_day(tbl_rows[hdr_idx + 1][day_col] if len(tbl_rows[hdr_idx + 1]) > day_col else ""):
                            p_hit = _extract_period_num_from_hdr(tbl_rows[hdr_idx + 1][ci])
                    if p_hit:
                        period_cols.append((ci, p_hit))
                if len(period_cols) < 5:
                    period_cols = []
                    p_num = 1
                    for ci in range(day_col + 1, len(hdr)):
                        col_txt = " ".join(str(r[ci] or "") for r in tbl_rows[hdr_idx:] if len(r) > ci).lower()
                        if "break" in col_txt or "lunch" in col_txt:
                            continue
                        if p_num <= 7:
                            period_cols.append((ci, str(p_num)))
                            p_num += 1

                for row in tbl_rows[hdr_idx + 1:]:
                    if not row or len(row) <= day_col:
                        continue
                    day_raw = _canon_tt_day(row[day_col])
                    if not day_raw:
                        continue
                    day_sched = {}
                    raw_vals = []
                    for ci, pnum in period_cols:
                        val = row[ci] if len(row) > ci else None
                        raw_vals.append((pnum, val))

                    resolved = []
                    last_code = ""
                    for idx, (pnum, val) in enumerate(raw_vals):
                        if _is_continuation_cell(val) and last_code:
                            code_clean = last_code
                        else:
                            code_clean = _clean_cell_code(val)
                            last_code = code_clean
                        resolved.append((pnum, code_clean))

                    counts = {}
                    for _, cc in resolved:
                        if cc:
                            counts[cc.upper()] = counts.get(cc.upper(), 0) + 1

                    for pnum, cc in resolved:
                        if not cc:
                            continue
                        cc_u = cc.upper()
                        is_block = counts.get(cc_u, 1) >= 2 or "/" in cc_u
                        info = (
                            faculty_lookup.get((cc_u, "PRAC" if is_block else "THEO"))
                            or faculty_lookup.get((cc_u, "ANY"))
                        )
                        sname, st_objs, stype = info if info else (cc, [], "Practical" if is_block else "Theory")
                        st1 = st_objs[0] if len(st_objs) > 0 else None
                        st2 = st_objs[1] if len(st_objs) > 1 else None
                        day_sched[pnum] = {
                            "subject_code": cc,
                            "subject_name": sname,
                            "staff_id": st1["id"] if st1 else "",
                            "staff_name": st1["name"] if st1 else "",
                            "staff2_id": st2["id"] if st2 else "",
                            "staff2_name": st2["name"] if st2 else "",
                            "slot_type": "Practical" if is_block else stype,
                            "room": room,
                        }
                    if day_sched:
                        out_sched[day_raw] = day_sched
                return out_sched

            sec_sched = _parse_grid_rows(grid_tbl)
            if not sec_sched:
                w_grid = _parse_tt_grid_from_words(page)
                if w_grid and w_grid is not grid_tbl:
                    sec_sched = _parse_grid_rows(w_grid)

            sec_slot_count = sum(len(d) for d in sec_sched.values())
            total_slots_imported += sec_slot_count
            total_subjects_imported += len(sub_meta)

            if sec_sched or sec not in tt["schedules"]:
                tt["schedules"][sec] = sec_sched
            tt["meta"][sec] = {
                "room": room,
                "wef": wef,
                "advisor1": advisor1,
                "advisor2": advisor2,
                "subjects": sub_meta,
            }
            imported_sections.append(sec)

    save_sections(sections_list)
    save_staff_list(staff_list)
    save_timetable(tt)
    background_backup("timetable_import_pdf")
    return jsonify({
        "ok": True,
        "sections": imported_sections,
        "count": len(imported_sections),
        "slots_imported": total_slots_imported,
        "subjects_imported": total_subjects_imported,
        "staff_total": len(staff_list),
    })

@app.route("/api/timetable/template")
@login_required
def api_timetable_template():
    import openpyxl
    from openpyxl.styles import Font, PatternFill
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Timetable_Bulk"
    headers = ["Section", "Day", "Period (1-7)", "Subject Code", "Subject Name", "Staff Name or Code", "Room", "Slot Type (Theory/Practical/Tutorial/General)"]
    ws.append(headers)
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="16213E")
    ws.append(["AERO", "Monday", 1, "26MA103", "Applied Calculus and Matrix Theory", "Ms. M. Manimegalai", "G06", "Theory"])
    ws.append(["AERO", "Monday", 2, "26CY101", "Applied Chemistry", "Ms. J. Shoba", "G06", "Theory"])
    for i, w in enumerate([14, 14, 14, 16, 34, 26, 12, 24], 1):
        ws.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w
    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", as_attachment=True, download_name="HIT_Timetable_Template.xlsx")

@app.route("/api/timetable/import-excel", methods=["POST"])
@login_required
def api_timetable_import_excel():
    import openpyxl
    f = request.files.get("file")
    if not f:
        return jsonify({"error": "No Excel file uploaded"}), 400
    try:
        wb = openpyxl.load_workbook(f, data_only=True)
    except Exception as e:
        return jsonify({"error": f"Invalid Excel file: {e}"}), 400

    ws = wb.active
    rows = list(ws.iter_rows(values_only=True))
    if len(rows) < 2:
        return jsonify({"error": "Excel has no data rows"}), 400

    tt = get_timetable()
    staff_list = get_staff_list()
    by_norm = {_norm_staff_key(s.get("name", "")): s for s in staff_list}
    by_code = {s.get("staff_code", "").upper(): s for s in staff_list}
    updated_secs = set()
    slots_added = 0

    for row in rows[1:]:
        if not row or not row[0] or not row[1] or not row[2]:
            continue
        sec = str(row[0]).strip()
        day = str(row[1]).strip().title()
        pnum = str(row[2]).strip()
        if day not in TT_DAYS or not pnum:
            continue
        code = str(row[3] or "").strip() if len(row) > 3 else ""
        sname = str(row[4] or "").strip() if len(row) > 4 else ""
        st_ref = str(row[5] or "").strip() if len(row) > 5 else ""
        room = str(row[6] or "").strip() if len(row) > 6 else ""
        stype = str(row[7] or "Theory").strip() if len(row) > 7 else "Theory"
        if not code and not sname:
            continue

        st_obj = by_code.get(st_ref.upper()) or by_norm.get(_norm_staff_key(st_ref))
        if not st_obj and st_ref:
            st_obj = _ensure_staff(staff_list, by_norm, st_ref, subj_code=code)
            if st_obj:
                by_code[st_obj["staff_code"].upper()] = st_obj

        tt["schedules"].setdefault(sec, {}).setdefault(day, {})[pnum] = {
            "subject_code": code,
            "subject_name": sname or code,
            "staff_id": st_obj["id"] if st_obj else "",
            "staff_name": st_obj["name"] if st_obj else st_ref,
            "staff2_id": "",
            "staff2_name": "",
            "slot_type": stype or "Theory",
            "room": room,
        }
        updated_secs.add(sec)
        slots_added += 1

    save_staff_list(staff_list)
    save_timetable(tt)
    background_backup("timetable_import_excel")
    return jsonify({"ok": True, "slots": slots_added, "sections": sorted(updated_secs)})


# ── Generalized Timetable Generator & Term Snapshots ─────────────────────────
def _infer_dept_from_section(sec):
    s = (sec or "").strip()
    if not s:
        return ""
    if "-" in s:
        return s.split("-", 1)[0].strip()
    return s

def get_tt_generator_config():
    cfg = get_config()
    tt = get_timetable()
    saved = load_json(TIMETABLE_GEN_FILE, None)
    all_secs = get_sections()
    meta_map = tt.get("meta") or {}

    if not isinstance(saved, dict):
        saved = {}

    settings = saved.get("settings") if isinstance(saved.get("settings"), dict) else {}
    default_settings = {
        "academic_year": (tt.get("term_meta") or {}).get("academic_year") or cfg.get("academic_year", "2026-2027"),
        "semester": (tt.get("term_meta") or {}).get("semester") or "II Semester",
        "wef": (tt.get("term_meta") or {}).get("wef") or "",
        "active_days": list(TT_DAYS),
        "sat_max_period": 7,
        "max_staff_hours_per_day": 5,
        "max_consecutive_same_theory": 1,
        "allow_lab_across_break": True,
        "archive_current": True,
        "sync_subject_groups": False,
    }
    for k, v in default_settings.items():
        if k not in settings:
            settings[k] = v

    saved_secs = saved.get("sections") if isinstance(saved.get("sections"), list) else []
    if saved_secs:
        merged_secs = []
        for prev in saved_secs:
            if not isinstance(prev, dict) or not (prev.get("section") or "").strip():
                continue
            sec = prev["section"].strip()
            m = meta_map.get(sec, {}) if isinstance(meta_map.get(sec), dict) else {}
            merged_secs.append({
                "section": sec,
                "department": prev.get("department") or m.get("department") or _infer_dept_from_section(sec),
                "semester": prev.get("semester") or m.get("semester") or settings["semester"],
                "room": prev.get("room") if prev.get("room") is not None else m.get("room", ""),
                "advisor1": prev.get("advisor1") if prev.get("advisor1") is not None else m.get("advisor1", ""),
                "advisor2": prev.get("advisor2") if prev.get("advisor2") is not None else m.get("advisor2", ""),
                "enabled": prev.get("enabled", True),
            })
    else:
        merged_secs = []
        for sec in all_secs:
            m = meta_map.get(sec, {}) if isinstance(meta_map.get(sec), dict) else {}
            merged_secs.append({
                "section": sec,
                "department": m.get("department") or _infer_dept_from_section(sec),
                "semester": m.get("semester") or settings["semester"],
                "room": m.get("room", ""),
                "advisor1": m.get("advisor1", ""),
                "advisor2": m.get("advisor2", ""),
                "enabled": True,
            })

    allocations = saved.get("allocations") if isinstance(saved.get("allocations"), list) else []
    staff_constraints = saved.get("staff_constraints") if isinstance(saved.get("staff_constraints"), list) else []

    return {
        "settings": settings,
        "sections": merged_secs,
        "allocations": allocations,
        "staff_constraints": staff_constraints,
    }

def save_tt_generator_config(data):
    save_json(TIMETABLE_GEN_FILE, data)

def get_tt_terms():
    terms = load_json(TIMETABLE_TERMS_FILE, [])
    return terms if isinstance(terms, list) else []

def save_tt_terms(terms):
    save_json(TIMETABLE_TERMS_FILE, terms)

def _archive_current_timetable(label=""):
    tt = get_timetable()
    has_slots = any(bool(days) for days in (tt.get("schedules") or {}).values())
    if not has_slots:
        return None
    tm = tt.get("term_meta") or {}
    cfg = get_config()
    auto_label = label or f"{tm.get('academic_year') or cfg.get('academic_year', '')} — {tm.get('semester') or cfg.get('semester', 'Archived')}".strip(" —")
    if not auto_label:
        auto_label = f"Snapshot {datetime.datetime.now().strftime('%Y-%m-%d %H:%M')}"
    terms = get_tt_terms()
    rec = {
        "id": f"term_{uuid.uuid4().hex[:8]}",
        "label": auto_label,
        "academic_year": tm.get("academic_year") or cfg.get("academic_year", ""),
        "semester": tm.get("semester") or cfg.get("semester", ""),
        "wef": tm.get("wef", ""),
        "saved_at": datetime.datetime.now().isoformat(timespec="seconds"),
        "sections_count": len([s for s, d in (tt.get("schedules") or {}).items() if d]),
        "timetable": json.loads(json.dumps(tt)),
    }
    terms.insert(0, rec)
    save_tt_terms(terms[:20])
    return rec

def _parse_fixed_slots(raw_txt, active_days, valid_pnums):
    """Parse expressions like 'Monday-1, Wed-P7, Sat-5..7' into [(day, pnum), ...]."""
    if not raw_txt:
        return []
    out = []
    valid_set = set(str(p) for p in valid_pnums)
    active_set = set(active_days)
    for part in re.split(r"[,;\n]+", str(raw_txt)):
        tok = part.strip()
        if not tok:
            continue
        m = re.match(r"^([A-Za-z]+)\s*[-:/\s]\s*P?(\d)(?:\s*(?:\.\.|-|to)\s*P?(\d))?$", tok, re.I)
        if not m:
            continue
        day = _canon_tt_day(m.group(1))
        if not day or day not in active_set:
            continue
        p_start = int(m.group(2))
        p_end = int(m.group(3)) if m.group(3) else p_start
        for pn in range(min(p_start, p_end), max(p_start, p_end) + 1):
            ps = str(pn)
            if ps in valid_set and (day, ps) not in out:
                out.append((day, ps))
    return out

def _parse_block_sizes(weekly_hours, slot_type, block_pattern=""):
    hrs = max(0, int(weekly_hours or 0))
    if hrs == 0:
        return []
    pat = (block_pattern or "").strip().lower()
    if pat and pat != "auto":
        nums = [int(x) for x in re.findall(r"\d+", pat) if int(x) > 0]
        if nums:
            total = sum(nums)
            if total == hrs:
                return nums
            if total < hrs:
                return nums + [1] * (hrs - total)
            # Trim excess gracefully
            trimmed, acc = [], 0
            for n in nums:
                if acc + n <= hrs:
                    trimmed.append(n)
                    acc += n
            if acc < hrs:
                trimmed.extend([1] * (hrs - acc))
            return trimmed
    if (slot_type or "").lower() == "practical":
        if hrs == 1:
            return [1]
        if hrs == 2:
            return [2]
        if hrs == 3:
            return [3]
        if hrs == 4:
            return [2, 2]
        if hrs == 5:
            return [3, 2]
        if hrs == 6:
            return [3, 3]
        blocks = []
        rem = hrs
        while rem >= 3:
            blocks.append(3)
            rem -= 3
        if rem == 2:
            blocks.append(2)
        elif rem == 1:
            if blocks:
                blocks[-1] -= 1
                blocks.append(2)
            else:
                blocks.append(1)
        return blocks
    return [1] * hrs

def _resolve_gen_staff(staff_list, by_norm, by_code, raw_ref, dept="", subj_code=""):
    ref = re.sub(r"\s+", " ", (raw_ref or "").strip())
    if not ref:
        return None
    # Check code first
    st = by_code.get(ref.upper())
    if not st:
        name_part, parsed_dept = _parse_faculty_entry(ref)
        eff_dept = (dept or parsed_dept or "").strip()
        st = by_norm.get(_norm_staff_key(name_part))
        if not st:
            st = _ensure_staff(staff_list, by_norm, f"{name_part} / {eff_dept}" if eff_dept else name_part, subj_code=subj_code)
            if st:
                by_code[st["staff_code"].upper()] = st
        else:
            if eff_dept and not st.get("department"):
                st["department"] = eff_dept
            if subj_code and subj_code not in st.get("subjects", []):
                st.setdefault("subjects", []).append(subj_code)
    else:
        if dept and not st.get("department"):
            st["department"] = dept
        if subj_code and subj_code not in st.get("subjects", []):
            st.setdefault("subjects", []).append(subj_code)
    return st

def _run_timetable_scheduler(gen_cfg, tt, staff_list, seed=None):
    import random
    rng = random.Random(seed) if seed is not None else random.Random()

    settings = gen_cfg.get("settings") or {}
    active_days = [d for d in (settings.get("active_days") or TT_DAYS) if d in TT_DAYS]
    if not active_days:
        active_days = list(TT_DAYS)
    periods = tt.get("periods") or DEFAULT_TT_PERIODS
    pnums = [str(p["num"]) for p in periods]
    fn_pnums = [str(p["num"]) for p in periods if str(p.get("session", "FN")).upper() == "FN"]
    an_pnums = [str(p["num"]) for p in periods if str(p.get("session", "FN")).upper() == "AN"]
    sat_max_p = int(settings.get("sat_max_period") or len(periods))
    max_staff_per_day = int(settings.get("max_staff_hours_per_day") or 6)
    allow_lab_across_break = bool(settings.get("allow_lab_across_break", True))

    sec_entries = [s for s in (gen_cfg.get("sections") or []) if s.get("enabled", True) and (s.get("section") or "").strip()]
    target_secs = [s["section"].strip() for s in sec_entries]
    sec_info = {s["section"].strip(): s for s in sec_entries}
    if not target_secs:
        return {"ok": False, "error": "No enabled sections configured to generate."}

    # Available (day, pnum) slots per section
    def valid_pnums_for_day(day):
        if day == "Saturday" and sat_max_p < len(periods):
            return [str(p["num"]) for p in periods if int(p["num"]) <= sat_max_p]
        return list(pnums)

    # Expand allocations (supports single section, comma-separated, or ALL / DEPT)
    by_norm = {_norm_staff_key(s.get("name", "")): s for s in staff_list}
    by_code = {s.get("staff_code", "").upper(): s for s in staff_list}
    sec_norm_map = {s.lower(): s for s in target_secs}

    expanded = []
    warnings = []
    for raw_a in (gen_cfg.get("allocations") or []):
        sec_spec = (raw_a.get("section") or "").strip()
        if not sec_spec:
            continue
        alloc_dept = (raw_a.get("department") or "").strip()
        code = (raw_a.get("subject_code") or "").strip()
        name = (raw_a.get("subject_name") or "").strip()
        if not code and not name:
            continue
        if not code:
            code = name.upper()[:12]
        if not name:
            name = code

        if sec_spec.upper() in ("ALL", "*"):
            matched_secs = list(target_secs)
        elif sec_spec.upper() == "DEPT" and alloc_dept:
            matched_secs = [s for s in target_secs if (sec_info[s].get("department") or "").strip().lower() == alloc_dept.lower()]
        else:
            matched_secs = []
            for tok in re.split(r"[,;]+", sec_spec):
                t = tok.strip()
                if not t:
                    continue
                if t.lower() in sec_norm_map:
                    matched_secs.append(sec_norm_map[t.lower()])

        if not matched_secs:
            continue

        hrs = int(raw_a.get("weekly_hours") or 0)
        if hrs <= 0:
            continue

        stype = (raw_a.get("slot_type") or raw_a.get("division") or "Theory").strip().title()
        if stype not in ("Theory", "Practical", "Tutorial", "General"):
            stype = "Theory"

        st1 = _resolve_gen_staff(staff_list, by_norm, by_code, raw_a.get("staff_name", ""), raw_a.get("staff_dept", ""), code)
        st2 = _resolve_gen_staff(staff_list, by_norm, by_code, raw_a.get("staff2_name", ""), raw_a.get("staff2_dept", ""), code)

        for sec in matched_secs:
            sec_room = (sec_info[sec].get("room") or "").strip()
            custom_room = (raw_a.get("room") or "").strip()
            eff_room = custom_room or sec_room
            is_shared_room = bool(custom_room and custom_room.lower() != sec_room.lower())
            cap = max(1, int(raw_a.get("room_capacity") or 1))
            expanded.append({
                "section": sec,
                "department": alloc_dept or sec_info[sec].get("department") or "",
                "semester": (raw_a.get("semester") or sec_info[sec].get("semester") or settings.get("semester") or "").strip(),
                "subject_code": code,
                "subject_name": name,
                "slot_type": stype,
                "weekly_hours": hrs,
                "block_pattern": (raw_a.get("block_pattern") or "auto").strip(),
                "staff_id": st1["id"] if st1 else "",
                "staff_name": st1["name"] if st1 else (raw_a.get("staff_name") or "").strip(),
                "staff2_id": st2["id"] if st2 else "",
                "staff2_name": st2["name"] if st2 else (raw_a.get("staff2_name") or "").strip(),
                "room": eff_room,
                "is_shared_room": is_shared_room,
                "room_capacity": cap,
                "fixed_slots": _parse_fixed_slots(raw_a.get("fixed_slots", ""), active_days, pnums),
            })

    if not expanded:
        return {"ok": False, "error": "No valid subject allocations found for the enabled sections."}

    # Pre-check total section hours & staff capacity
    sec_cap = {sec: sum(len(valid_pnums_for_day(d)) for d in active_days) for sec in target_secs}
    sec_req = {sec: 0 for sec in target_secs}
    staff_req = {}
    for al in expanded:
        sec_req[al["section"]] += al["weekly_hours"]
        for sid in (al["staff_id"], al["staff2_id"]):
            if sid:
                staff_req[sid] = staff_req.get(sid, 0) + al["weekly_hours"]

    for sec, req_h in sec_req.items():
        if req_h > sec_cap[sec]:
            return {"ok": False, "error": f"Section {sec} requests {req_h} hours/week, exceeding available {sec_cap[sec]} slots."}
        if req_h == 0:
            warnings.append(f"Section {sec} has 0 subject hours allocated.")

    # Staff constraints lookup
    st_constraints = {}
    for sc in (gen_cfg.get("staff_constraints") or []):
        sname = (sc.get("staff_name") or "").strip()
        st = by_code.get(sname.upper()) or by_norm.get(_norm_staff_key(sname))
        if st:
            st_constraints[st["id"]] = {
                "max_per_day": int(sc.get("max_per_day") or max_staff_per_day),
                "unavailable": set(_parse_fixed_slots(sc.get("unavailable", ""), active_days, pnums)),
            }

    total_week_slots = sum(len(valid_pnums_for_day(d)) for d in active_days)
    staff_name_map = {s["id"]: s["name"] for s in staff_list}
    for sid, req_h in staff_req.items():
        if req_h > total_week_slots:
            return {"ok": False, "error": f"Staff '{staff_name_map.get(sid, sid)}' is assigned {req_h} hours/week, exceeding {total_week_slots} total weekly periods."}

    # Initialize occupancy from non-target sections so cross-section clashes never happen
    schedules = json.loads(json.dumps(tt.get("schedules") or {}))
    for sec in target_secs:
        schedules[sec] = {d: {} for d in active_days}

    staff_busy = {}       # (staff_id, day, pnum) -> sec
    staff_day_hrs = {}    # (staff_id, day) -> count
    room_busy = {}        # (room_low, day, pnum) -> count
    fixed_positions = set()  # (sec, day, pnum)

    for sec, days_dict in schedules.items():
        if sec in sec_info:
            continue
        sec_def_room = ((tt.get("meta") or {}).get(sec) or {}).get("room", "").strip().lower()
        for day, pmap in (days_dict or {}).items():
            for pnum, sl in (pmap or {}).items():
                if not sl:
                    continue
                for sid in (sl.get("staff_id"), sl.get("staff2_id")):
                    if sid:
                        staff_busy[(sid, day, str(pnum))] = sec
                        staff_day_hrs[(sid, day)] = staff_day_hrs.get((sid, day), 0) + 1
                rm = (sl.get("room") or "").strip().lower()
                if rm and rm != sec_def_room:
                    room_busy[(rm, day, str(pnum))] = room_busy.get((rm, day, str(pnum)), 0) + 1

    def staff_ids_of(task):
        return [x for x in (task.get("staff_id"), task.get("staff2_id")) if x]

    def can_place(sec, day, p_list, task, ignore_daily_cap=False):
        day_valid = set(valid_pnums_for_day(day))
        for p in p_list:
            if p not in day_valid:
                return False
            if schedules[sec].get(day, {}).get(p):
                return False
            for sid in staff_ids_of(task):
                if (sid, day, p) in staff_busy:
                    return False
                c = st_constraints.get(sid)
                if c and (day, p) in c["unavailable"]:
                    return False
            if task.get("is_shared_room") and task.get("room"):
                rm = task["room"].strip().lower()
                if room_busy.get((rm, day, p), 0) >= task.get("room_capacity", 1):
                    return False
        if not ignore_daily_cap:
            for sid in staff_ids_of(task):
                cap = (st_constraints.get(sid) or {}).get("max_per_day", max_staff_per_day)
                if staff_day_hrs.get((sid, day), 0) + len(p_list) > cap:
                    return False
        return True

    def place_task(sec, day, p_list, task, is_fixed=False):
        slot_obj = {
            "subject_code": task["subject_code"],
            "subject_name": task["subject_name"],
            "staff_id": task["staff_id"],
            "staff_name": task["staff_name"],
            "staff2_id": task["staff2_id"],
            "staff2_name": task["staff2_name"],
            "slot_type": task["slot_type"],
            "room": task["room"],
        }
        for p in p_list:
            schedules[sec].setdefault(day, {})[p] = dict(slot_obj)
            if is_fixed:
                fixed_positions.add((sec, day, p))
            for sid in staff_ids_of(task):
                staff_busy[(sid, day, p)] = sec
                staff_day_hrs[(sid, day)] = staff_day_hrs.get((sid, day), 0) + 1
            if task.get("is_shared_room") and task.get("room"):
                rm = task["room"].strip().lower()
                room_busy[(rm, day, p)] = room_busy.get((rm, day, p), 0) + 1

    def remove_single(sec, day, p):
        sl = schedules[sec].get(day, {}).pop(p, None)
        if not sl:
            return None
        for sid in (sl.get("staff_id"), sl.get("staff2_id")):
            if sid:
                staff_busy.pop((sid, day, p), None)
                staff_day_hrs[(sid, day)] = max(0, staff_day_hrs.get((sid, day), 1) - 1)
        sec_def_room = (sec_info[sec].get("room") or "").strip().lower()
        rm = (sl.get("room") or "").strip().lower()
        if rm and rm != sec_def_room:
            room_busy[(rm, day, p)] = max(0, room_busy.get((rm, day, p), 1) - 1)
        return sl

    # Build task list (fixed -> blocks -> singles)
    block_tasks = []
    single_tasks = []
    unplaced = []

    for al in expanded:
        fixed = list(al["fixed_slots"])
        rem_hours = al["weekly_hours"]
        # Place fixed slots first
        for fday, fp in fixed:
            if rem_hours <= 0:
                break
            if can_place(al["section"], fday, [fp], al, ignore_daily_cap=True):
                place_task(al["section"], fday, [fp], al, is_fixed=True)
                rem_hours -= 1
            else:
                warnings.append(f"Fixed slot {al['section']} {fday} P{fp} for {al['subject_code']} conflicted; will try auto-placing.")

        if rem_hours <= 0:
            continue
        sizes = _parse_block_sizes(rem_hours, al["slot_type"], al["block_pattern"])
        for sz in sizes:
            if sz >= 2:
                block_tasks.append((sz, al))
            else:
                single_tasks.append(al)

    # Valid contiguous windows inside FN and AN (never cross Lunch)
    def windows_for_size(sz, day):
        vp = set(valid_pnums_for_day(day))
        wins = []
        for grp in (fn_pnums, an_pnums):
            avail = [p for p in grp if p in vp]
            for i in range(len(avail) - sz + 1):
                w = avail[i : i + sz]
                # Break falls between P2 and P3 in standard 4-FN layout
                crosses_break = ("2" in w and "3" in w and grp is fn_pnums)
                if sz == 2 and crosses_break and not allow_lab_across_break:
                    continue
                if sz == 3 and crosses_break and not allow_lab_across_break:
                    continue
                wins.append((crosses_break, w))
        # Prefer windows that do not cross break
        wins.sort(key=lambda x: x[0])
        return [w for _, w in wins]

    # Sort block tasks: MRV (larger size, shared room, dual staff, busier staff)
    block_tasks.sort(
        key=lambda item: (
            -item[0],
            -(1 if item[1]["is_shared_room"] else 0),
            -(1 if item[1]["staff2_id"] else 0),
            -max([staff_req.get(sid, 0) for sid in staff_ids_of(item[1])] or [0]),
        )
    )

    # Track blocks per (sec, day) to spread labs nicely
    sec_day_blocks = {(sec, d): 0 for sec in target_secs for d in active_days}

    for sz, task in block_tasks:
        sec = task["section"]
        candidates = []
        for day in active_days:
            for w in windows_for_size(sz, day):
                for ignore_cap in (False, True):
                    if can_place(sec, day, w, task, ignore_daily_cap=ignore_cap):
                        # Score lower = better
                        same_code_day = sum(
                            1 for sl in schedules[sec].get(day, {}).values()
                            if sl.get("subject_code") == task["subject_code"]
                        )
                        crosses_brk = 1 if ("2" in w and "3" in w) else 0
                        st_load = sum(staff_day_hrs.get((sid, day), 0) for sid in staff_ids_of(task))
                        score = (
                            100 * (1 if ignore_cap else 0)
                            + 40 * same_code_day
                            + 15 * sec_day_blocks[(sec, day)]
                            + 5 * crosses_brk
                            + st_load
                            + rng.random() * 0.5
                        )
                        candidates.append((score, day, w))
                        break
        if candidates:
            candidates.sort(key=lambda x: x[0])
            _, best_day, best_w = candidates[0]
            place_task(sec, best_day, best_w, task)
            sec_day_blocks[(sec, best_day)] += 1
        else:
            unplaced.append({"section": sec, "subject_code": task["subject_code"], "hours": sz, "staff": task["staff_name"], "reason": f"No clash-free {sz}-period block available"})

    # Sort single tasks by most constrained staff & highest weekly hours
    single_tasks.sort(
        key=lambda t: (
            -max([staff_req.get(sid, 0) for sid in staff_ids_of(t)] or [0]),
            -t["weekly_hours"],
            t["section"],
        )
    )

    def score_single_slot(sec, day, pnum, task, ignore_cap=False):
        day_sched = schedules[sec].get(day, {})
        same_sub_on_day = sum(1 for sl in day_sched.values() if sl.get("subject_code") == task["subject_code"])
        pi = int(pnum)
        adj_same = 0
        for adj in (str(pi - 1), str(pi + 1)):
            if adj in day_sched and day_sched[adj].get("subject_code") == task["subject_code"]:
                adj_same += 1
        st_load = sum(staff_day_hrs.get((sid, day), 0) for sid in staff_ids_of(task))
        # Prefer FN for Theory, AN for General/Sports if free
        sess_pref = 0
        if task["slot_type"] == "General" and pnum in fn_pnums:
            sess_pref = 2
        elif task["slot_type"] == "Theory" and pnum in an_pnums:
            sess_pref = 1
        return (
            100 * (1 if ignore_cap else 0)
            + 50 * adj_same
            + 20 * same_sub_on_day
            + 3 * st_load
            + sess_pref
            + rng.random() * 0.5
        )

    def try_place_single(task):
        sec = task["section"]
        cands = []
        for day in active_days:
            for pnum in valid_pnums_for_day(day):
                if can_place(sec, day, [pnum], task, ignore_daily_cap=False):
                    cands.append((score_single_slot(sec, day, pnum, task, False), day, pnum))
        if not cands:
            for day in active_days:
                for pnum in valid_pnums_for_day(day):
                    if can_place(sec, day, [pnum], task, ignore_daily_cap=True):
                        cands.append((score_single_slot(sec, day, pnum, task, True), day, pnum))
        if cands:
            cands.sort(key=lambda x: x[0])
            _, d, p = cands[0]
            place_task(sec, d, [p], task)
            return True
        return False

    def try_swap_repair_single(task):
        """Relocate an existing non-fixed single slot in the same section to free a slot for task."""
        sec = task["section"]
        for day in active_days:
            for pnum in valid_pnums_for_day(day):
                existing = schedules[sec].get(day, {}).get(pnum)
                if not existing or (sec, day, pnum) in fixed_positions:
                    continue
                if existing.get("slot_type") == "Practical":
                    continue
                # Temporarily pop existing
                saved = remove_single(sec, day, pnum)
                if can_place(sec, day, [pnum], task, ignore_daily_cap=True):
                    saved_task = {
                        "section": sec,
                        "subject_code": saved.get("subject_code", ""),
                        "subject_name": saved.get("subject_name", ""),
                        "slot_type": saved.get("slot_type", "Theory"),
                        "staff_id": saved.get("staff_id", ""),
                        "staff_name": saved.get("staff_name", ""),
                        "staff2_id": saved.get("staff2_id", ""),
                        "staff2_name": saved.get("staff2_name", ""),
                        "room": saved.get("room", ""),
                        "is_shared_room": bool((saved.get("room") or "").strip().lower() != (sec_info[sec].get("room") or "").strip().lower()),
                        "room_capacity": 1,
                    }
                    # Find new home for saved_task
                    moved = False
                    for nday in active_days:
                        for npnum in valid_pnums_for_day(nday):
                            if (nday, npnum) == (day, pnum):
                                continue
                            if can_place(sec, nday, [npnum], saved_task, ignore_daily_cap=True):
                                place_task(sec, nday, [npnum], saved_task)
                                place_task(sec, day, [pnum], task)
                                moved = True
                                break
                        if moved:
                            break
                    if moved:
                        return True
                # Restore saved if repair failed
                for sid in (saved.get("staff_id"), saved.get("staff2_id")):
                    if sid:
                        staff_busy[(sid, day, pnum)] = sec
                        staff_day_hrs[(sid, day)] = staff_day_hrs.get((sid, day), 0) + 1
                sec_def_room = (sec_info[sec].get("room") or "").strip().lower()
                rm = (saved.get("room") or "").strip().lower()
                if rm and rm != sec_def_room:
                    room_busy[(rm, day, pnum)] = room_busy.get((rm, day, pnum), 0) + 1
                schedules[sec].setdefault(day, {})[pnum] = saved
        return False

    for task in single_tasks:
        if not try_place_single(task):
            if not try_swap_repair_single(task):
                unplaced.append({
                    "section": task["section"],
                    "subject_code": task["subject_code"],
                    "hours": 1,
                    "staff": task["staff_name"],
                    "reason": "Staff or room busy in all remaining free periods of this section",
                })

    # Update timetable meta and schedules
    div_order = {"Theory": 0, "Practical": 1, "Tutorial": 2, "General": 3}
    meta = dict(tt.get("meta") or {})
    summary_by_section = {}
    slots_placed = 0

    for sec in target_secs:
        sec_sched = schedules[sec]
        sec_slots = sum(len(d) for d in sec_sched.values())
        slots_placed += sec_slots
        sec_allocs = [a for a in expanded if a["section"] == sec]
        sec_allocs.sort(key=lambda a: (div_order.get(a["slot_type"], 9), a["subject_code"]))
        sub_meta = []
        for a in sec_allocs:
            fac_str = ", ".join(x for x in (a["staff_name"], a["staff2_name"]) if x)
            sub_meta.append({
                "division": a["slot_type"],
                "code": a["subject_code"],
                "name": a["subject_name"],
                "hours": str(a["weekly_hours"]),
                "faculty": fac_str,
                "department": a["department"],
            })
        s_cfg = sec_info[sec]
        meta[sec] = {
            "department": s_cfg.get("department") or _infer_dept_from_section(sec),
            "semester": s_cfg.get("semester") or settings.get("semester", ""),
            "academic_year": settings.get("academic_year", ""),
            "room": s_cfg.get("room", ""),
            "wef": settings.get("wef", ""),
            "advisor1": s_cfg.get("advisor1", ""),
            "advisor2": s_cfg.get("advisor2", ""),
            "subjects": sub_meta,
        }
        summary_by_section[sec] = {
            "slots_placed": sec_slots,
            "capacity": sec_cap[sec],
            "subjects_count": len(sub_meta),
        }

    # Build staff workload summary across ALL sections
    workload = {}
    for sec, days_dict in schedules.items():
        for day, pmap in (days_dict or {}).items():
            for pnum, sl in (pmap or {}).items():
                if not sl:
                    continue
                for sid, sname in ((sl.get("staff_id"), sl.get("staff_name")), (sl.get("staff2_id"), sl.get("staff2_name"))):
                    if sid or sname:
                        key = sid or sname
                        if key not in workload:
                            workload[key] = {"staff_id": sid, "name": sname or staff_name_map.get(sid, sid), "hours": 0}
                        workload[key]["hours"] += 1

    tt["schedules"] = schedules
    tt["meta"] = meta
    tt["term_meta"] = {
        "academic_year": settings.get("academic_year", ""),
        "semester": settings.get("semester", ""),
        "wef": settings.get("wef", ""),
    }

    return {
        "ok": True,
        "sections_generated": target_secs,
        "slots_placed": slots_placed,
        "unplaced": unplaced,
        "warnings": warnings,
        "summary_by_section": summary_by_section,
        "staff_workload": sorted(workload.values(), key=lambda x: -x["hours"]),
    }

@app.route("/api/timetable/generator/config", methods=["GET"])
@login_required
def api_tt_gen_get():
    return jsonify(get_tt_generator_config())

@app.route("/api/timetable/generator/config", methods=["POST"])
@login_required
def api_tt_gen_save():
    d = request.json or {}
    cur = get_tt_generator_config()
    if isinstance(d.get("settings"), dict):
        cur["settings"].update(d["settings"])
    if isinstance(d.get("sections"), list):
        cur["sections"] = d["sections"]
    if isinstance(d.get("allocations"), list):
        cur["allocations"] = d["allocations"]
    if isinstance(d.get("staff_constraints"), list):
        cur["staff_constraints"] = d["staff_constraints"]
    save_tt_generator_config(cur)
    return jsonify({"ok": True, "config": cur})

@app.route("/api/timetable/generator/template", methods=["GET"])
@login_required
def api_tt_gen_template():
    import openpyxl
    from openpyxl.styles import Font, PatternFill
    prefill = request.args.get("prefill", "0") == "1"
    gen_cfg = get_tt_generator_config()
    settings = gen_cfg["settings"]

    wb = openpyxl.Workbook()
    fill_hdr = PatternFill("solid", fgColor="16213E")
    font_hdr = Font(bold=True, color="FFFFFF")

    # Sheet 1: Settings
    ws_set = wb.active
    ws_set.title = "Settings"
    ws_set.append(["Setting", "Value", "Notes"])
    for c in ws_set[1]:
        c.font = font_hdr; c.fill = fill_hdr
    ws_set.append(["Academic Year", settings.get("academic_year", "2026-2027"), "e.g. 2026-2027"])
    ws_set.append(["Semester", settings.get("semester", "II Semester"), "e.g. II Semester"])
    ws_set.append(["w.e.f", settings.get("wef", ""), "e.g. 04.01.2027"])
    ws_set.append(["Active Days", ",".join(settings.get("active_days") or TT_DAYS), "Comma-separated days"])
    ws_set.append(["Saturday Max Period", settings.get("sat_max_period", 7), "7 for full day, 4 for half day"])
    ws_set.append(["Max Staff Hours Per Day", settings.get("max_staff_hours_per_day", 5), "Soft daily limit per faculty"])
    ws_set.append(["Allow Lab Across Break", "YES" if settings.get("allow_lab_across_break", True) else "NO", "YES allows P2-P4 3-hr FN lab"])
    ws_set.column_dimensions["A"].width = 26
    ws_set.column_dimensions["B"].width = 44
    ws_set.column_dimensions["C"].width = 36

    # Sheet 2: Sections
    ws_sec = wb.create_sheet("Sections")
    ws_sec.append(["Section", "Department", "Semester", "Room No", "Class Advisor 1", "Advisor 2", "Enabled (YES/NO)"])
    for c in ws_sec[1]:
        c.font = font_hdr; c.fill = fill_hdr
    for s in gen_cfg["sections"]:
        ws_sec.append([
            s.get("section", ""),
            s.get("department", ""),
            s.get("semester", settings.get("semester", "")),
            s.get("room", ""),
            s.get("advisor1", ""),
            s.get("advisor2", ""),
            "YES" if s.get("enabled", True) else "NO",
        ])
    for i, w in enumerate([14, 14, 14, 12, 24, 24, 16], 1):
        ws_sec.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    # Sheet 3: Subjects_Faculty
    ws_sub = wb.create_sheet("Subjects_Faculty")
    ws_sub.append([
        "Section (or ALL)", "Department", "Semester", "Subject Code", "Subject Name",
        "Type (Theory/Practical/Tutorial/General)", "Weekly Hours", "Block Pattern (auto / 3 / 2+2)",
        "Primary Staff Name or Code", "Primary Staff Dept", "2nd Staff Name (Combined Lab)",
        "2nd Staff Dept", "Lab / Room Override", "Room Capacity", "Fixed Slots (e.g. Sat-7)"
    ])
    for c in ws_sub[1]:
        c.font = font_hdr; c.fill = fill_hdr
    if prefill and gen_cfg["allocations"]:
        for a in gen_cfg["allocations"]:
            ws_sub.append([
                a.get("section", ""), a.get("department", ""), a.get("semester", ""),
                a.get("subject_code", ""), a.get("subject_name", ""), a.get("slot_type", "Theory"),
                a.get("weekly_hours", 1), a.get("block_pattern", "auto"),
                a.get("staff_name", ""), a.get("staff_dept", ""),
                a.get("staff2_name", ""), a.get("staff2_dept", ""),
                a.get("room", ""), a.get("room_capacity", 1), a.get("fixed_slots", "")
            ])
    else:
        ws_sub.append(["CSE-A", "CSE", "II Semester", "26MA201", "Transforms and Partial Differential Equations", "Theory", 4, "auto", "Mr. S. Arivumani", "S&H", "", "", "", 1, ""])
        ws_sub.append(["CSE-A", "CSE", "II Semester", "26CS201", "Python Programming Laboratory", "Practical", 3, "3", "Mrs. Ramalakshmi.B", "CSE", "Mr. Murugan", "CSE", "CSE Lab 1", 1, ""])
        ws_sub.append(["ALL", "S&H", "II Semester", "SPORTS", "Sports", "General", 1, "auto", "Mr. K. Kannan", "S&H", "", "", "Ground", 2, ""])
    for i, w in enumerate([16, 14, 14, 16, 36, 20, 13, 18, 24, 16, 24, 14, 18, 14, 22], 1):
        ws_sub.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", as_attachment=True, download_name="HIT_Timetable_Generator_Template.xlsx")

@app.route("/api/timetable/generator/import-excel", methods=["POST"])
@login_required
def api_tt_gen_import_excel():
    import openpyxl
    f = request.files.get("file")
    if not f:
        return jsonify({"error": "No Excel file uploaded"}), 400
    try:
        wb = openpyxl.load_workbook(f, data_only=True)
    except Exception as e:
        return jsonify({"error": f"Invalid Excel file: {e}"}), 400

    cur = get_tt_generator_config()
    settings = dict(cur["settings"])

    # Parse Settings sheet if present
    if "Settings" in wb.sheetnames:
        ws = wb["Settings"]
        for row in list(ws.iter_rows(values_only=True))[1:]:
            if not row or not row[0]:
                continue
            k = str(row[0]).strip().lower()
            v = str(row[1] or "").strip() if len(row) > 1 else ""
            if "academic" in k and v:
                settings["academic_year"] = v
            elif "semester" in k and v:
                settings["semester"] = v
            elif "w.e.f" in k or "wef" in k:
                settings["wef"] = v
            elif "active days" in k and v:
                days = [_canon_tt_day(x) for x in v.split(",")]
                days = [d for d in days if d]
                if days:
                    settings["active_days"] = days
            elif "saturday" in k and v.isdigit():
                settings["sat_max_period"] = int(v)
            elif "max staff" in k and v.isdigit():
                settings["max_staff_hours_per_day"] = int(v)
            elif "across break" in k:
                settings["allow_lab_across_break"] = v.upper() in ("YES", "TRUE", "1")

    # Parse Sections sheet if present
    if "Sections" in wb.sheetnames:
        ws = wb["Sections"]
        secs = []
        for row in list(ws.iter_rows(values_only=True))[1:]:
            if not row or not row[0]:
                continue
            sec_name = str(row[0]).strip()
            secs.append({
                "section": sec_name,
                "department": str(row[1] or "").strip() if len(row) > 1 else _infer_dept_from_section(sec_name),
                "semester": str(row[2] or "").strip() if len(row) > 2 else settings["semester"],
                "room": str(row[3] or "").strip() if len(row) > 3 else "",
                "advisor1": str(row[4] or "").strip() if len(row) > 4 else "",
                "advisor2": str(row[5] or "").strip() if len(row) > 5 else "",
                "enabled": str(row[6] or "YES").strip().upper() not in ("NO", "FALSE", "0") if len(row) > 6 else True,
            })
        if secs:
            cur["sections"] = secs

    # Parse Subjects_Faculty (or active sheet if single-sheet upload)
    sub_ws = wb["Subjects_Faculty"] if "Subjects_Faculty" in wb.sheetnames else wb.active
    allocs = []
    for row in list(sub_ws.iter_rows(values_only=True))[1:]:
        if not row or not row[0]:
            continue
        sec_val = str(row[0] or "").strip()
        code = str(row[3] or "").strip() if len(row) > 3 else ""
        sname = str(row[4] or "").strip() if len(row) > 4 else ""
        if not code and not sname:
            continue
        try:
            wh = int(float(row[6])) if len(row) > 6 and row[6] is not None and str(row[6]).strip() else 1
        except (ValueError, TypeError):
            wh = 1
        try:
            cap = int(float(row[13])) if len(row) > 13 and row[13] is not None and str(row[13]).strip() else 1
        except (ValueError, TypeError):
            cap = 1
        allocs.append({
            "id": f"al_{uuid.uuid4().hex[:8]}",
            "section": sec_val,
            "department": str(row[1] or "").strip() if len(row) > 1 else "",
            "semester": str(row[2] or "").strip() if len(row) > 2 else settings["semester"],
            "subject_code": code,
            "subject_name": sname or code,
            "slot_type": str(row[5] or "Theory").strip().title() if len(row) > 5 else "Theory",
            "weekly_hours": wh,
            "block_pattern": str(row[7] or "auto").strip() if len(row) > 7 else "auto",
            "staff_name": str(row[8] or "").strip() if len(row) > 8 else "",
            "staff_dept": str(row[9] or "").strip() if len(row) > 9 else "",
            "staff2_name": str(row[10] or "").strip() if len(row) > 10 else "",
            "staff2_dept": str(row[11] or "").strip() if len(row) > 11 else "",
            "room": str(row[12] or "").strip() if len(row) > 12 else "",
            "room_capacity": max(1, cap),
            "fixed_slots": str(row[14] or "").strip() if len(row) > 14 else "",
        })
    if allocs:
        cur["allocations"] = allocs
    cur["settings"] = settings
    save_tt_generator_config(cur)
    return jsonify({"ok": True, "allocations_count": len(allocs), "sections_count": len(cur["sections"]), "config": cur})

@app.route("/api/timetable/generator/generate", methods=["POST"])
@login_required
def api_tt_gen_generate():
    d = request.json or {}
    gen_cfg = get_tt_generator_config()
    if isinstance(d.get("settings"), dict):
        gen_cfg["settings"].update(d["settings"])
    if isinstance(d.get("sections"), list):
        gen_cfg["sections"] = d["sections"]
    if isinstance(d.get("allocations"), list):
        gen_cfg["allocations"] = d["allocations"]
    if isinstance(d.get("staff_constraints"), list):
        gen_cfg["staff_constraints"] = d["staff_constraints"]

    save_tt_generator_config(gen_cfg)

    archived = None
    if gen_cfg["settings"].get("archive_current", True):
        archived = _archive_current_timetable()

    tt = get_timetable()
    staff_list = get_staff_list()
    seed = d.get("seed")
    res = _run_timetable_scheduler(gen_cfg, tt, staff_list, seed=seed)
    if not res.get("ok"):
        return jsonify(res), 400

    # Ensure all generated sections are registered in config.sections
    secs = get_sections()
    for s in res["sections_generated"]:
        if s not in secs:
            secs.append(s)
    save_sections(secs)
    save_staff_list(staff_list)
    save_timetable(tt)

    # Optionally sync subject_groups.json so Attendance/Marks dropdowns match new semester subjects
    if gen_cfg["settings"].get("sync_subject_groups"):
        groups = get_subject_groups()
        by_sec_subs = {}
        for sec in res["sections_generated"]:
            subs = (tt.get("meta") or {}).get(sec, {}).get("subjects") or []
            seen_c = set()
            clean_subs = []
            for sb in subs:
                c = sb.get("code", "").strip()
                if c and c not in seen_c:
                    seen_c.add(c)
                    clean_subs.append({"code": c, "name": sb.get("name", c)})
            by_sec_subs[sec] = clean_subs
        # Group sections with identical subject lists
        sig_groups = {}
        for sec, slist in by_sec_subs.items():
            sig = tuple((x["code"], x["name"]) for x in slist)
            sig_groups.setdefault(sig, []).append(sec)
        sem_lbl = gen_cfg["settings"].get("semester") or "Generated"
        for sig, glist in sig_groups.items():
            # Remove these sections from old groups
            for g in groups:
                g["sections"] = [x for x in g.get("sections", []) if x not in glist]
            gname = f"{sem_lbl} - {', '.join(glist[:2])}" + (f" (+{len(glist)-2})" if len(glist) > 2 else "")
            groups.append({
                "id": uuid.uuid4().hex[:12],
                "name": gname,
                "sections": glist,
                "subjects": [{"code": c, "name": n} for c, n in sig],
            })
        groups = [g for g in groups if g.get("sections")]
        save_subject_groups(groups)

    background_backup("timetable_auto_generated")
    if archived:
        res["archived_term"] = {"id": archived["id"], "label": archived["label"]}
    return jsonify(res)

@app.route("/api/timetable/terms", methods=["GET"])
@login_required
def api_tt_terms_list():
    terms = get_tt_terms()
    return jsonify([{
        "id": t.get("id"),
        "label": t.get("label"),
        "academic_year": t.get("academic_year", ""),
        "semester": t.get("semester", ""),
        "wef": t.get("wef", ""),
        "saved_at": t.get("saved_at", ""),
        "sections_count": t.get("sections_count", 0),
    } for t in terms])

@app.route("/api/timetable/terms/save", methods=["POST"])
@login_required
def api_tt_terms_save():
    d = request.json or {}
    label = (d.get("label") or "").strip()
    rec = _archive_current_timetable(label=label)
    if not rec:
        return jsonify({"error": "No active timetable slots to archive"}), 400
    return jsonify({"ok": True, "term": {"id": rec["id"], "label": rec["label"], "saved_at": rec["saved_at"]}})

@app.route("/api/timetable/terms/load", methods=["POST"])
@login_required
def api_tt_terms_load():
    d = request.json or {}
    tid = (d.get("id") or "").strip()
    terms = get_tt_terms()
    found = next((t for t in terms if t.get("id") == tid), None)
    if not found or not isinstance(found.get("timetable"), dict):
        return jsonify({"error": "Snapshot not found"}), 404
    if d.get("archive_current", True):
        _archive_current_timetable()
    save_timetable(found["timetable"])
    background_backup("timetable_term_restored")
    return jsonify({"ok": True, "label": found.get("label", "")})

@app.route("/api/timetable/terms/<tid>", methods=["DELETE"])
@login_required
def api_tt_terms_delete(tid):
    terms = [t for t in get_tt_terms() if t.get("id") != tid]
    save_tt_terms(terms)
    return jsonify({"ok": True})


# ══════════════════════════════════════════════════════════════════════════════
# STAFF LEAVE & SUBSTITUTION TRACKER
# ══════════════════════════════════════════════════════════════════════════════
def get_substitutions():
    data = load_json(SUBS_FILE, [])
    return data if isinstance(data, list) else []

def save_substitutions(data):
    save_json(SUBS_FILE, data)

@app.route("/api/substitutions", methods=["GET"])
@login_required
def api_subs_list():
    dt = request.args.get("date", "").strip()
    recs = get_substitutions()
    if dt:
        recs = [r for r in recs if r.get("date") == dt]
    recs.sort(key=lambda x: x.get("date", ""), reverse=True)
    return jsonify(recs)

@app.route("/api/substitutions/affected")
@login_required
def api_subs_affected():
    staff_id = request.args.get("staff_id", "").strip()
    dt = request.args.get("date", "").strip()
    if not staff_id or not dt:
        return jsonify({"error": "staff_id and date are required"}), 400
    try:
        day_name = datetime.date.fromisoformat(dt).strftime("%A")
    except ValueError:
        return jsonify({"error": "Invalid date format (YYYY-MM-DD)"}), 400

    tt = get_timetable()
    periods_meta = {str(p["num"]): p for p in tt["periods"]}
    all_staff = [s for s in get_staff_list() if s.get("status", "Active") == "Active"]

    # Staff already on leave on that date
    on_leave_ids = {r.get("staff_id") for r in get_substitutions() if r.get("date") == dt}

    affected = []
    for sec, days in tt["schedules"].items():
        day_sched = days.get(day_name, {})
        for pnum, slot in day_sched.items():
            if slot.get("staff_id") == staff_id:
                # Find who is busy in this same day_name + pnum
                busy_ids = set()
                for o_sec, o_days in tt["schedules"].items():
                    o_slot = (o_days.get(day_name) or {}).get(pnum)
                    if o_slot and o_slot.get("staff_id"):
                        busy_ids.add(o_slot["staff_id"])
                free_staff = [
                    {"id": st["id"], "name": st["name"], "staff_code": st.get("staff_code", ""), "department": st.get("department", "")}
                    for st in all_staff
                    if st["id"] != staff_id and st["id"] not in busy_ids and st["id"] not in on_leave_ids
                ]
                pinfo = periods_meta.get(str(pnum), {})
                affected.append({
                    "period": int(pnum) if str(pnum).isdigit() else pnum,
                    "period_label": pinfo.get("label", f"P{pnum}"),
                    "period_time": pinfo.get("time", ""),
                    "section": sec,
                    "subject_code": slot.get("subject_code", ""),
                    "subject_name": slot.get("subject_name", ""),
                    "room": slot.get("room", ""),
                    "free_staff": free_staff,
                })
    affected.sort(key=lambda x: int(x["period"]) if str(x["period"]).isdigit() else 99)
    return jsonify({"date": dt, "day": day_name, "affected": affected})

@app.route("/api/substitutions", methods=["POST"])
@login_required
def api_subs_save():
    d = request.json or {}
    staff_id = (d.get("staff_id") or "").strip()
    dt = (d.get("date") or "").strip()
    if not staff_id or not dt:
        return jsonify({"error": "Staff and Date are required"}), 400
    staff_name = (d.get("staff_name") or "").strip()
    if not staff_name:
        for st in get_staff_list():
            if st.get("id") == staff_id:
                staff_name = st.get("name", "")
                break

    recs = get_substitutions()
    rec_id = (d.get("id") or "").strip() or f"sub_{uuid.uuid4().hex[:8]}"
    rec = {
        "id": rec_id,
        "date": dt,
        "staff_id": staff_id,
        "staff_name": staff_name,
        "leave_type": (d.get("leave_type") or "CL").strip(),
        "reason": (d.get("reason") or "").strip(),
        "adjustments": d.get("adjustments") or [],
        "created_by": session.get("user", ""),
        "created_at": datetime.datetime.now().isoformat(timespec="seconds"),
    }
    idx = next((i for i, r in enumerate(recs) if r.get("id") == rec_id), None)
    if idx is not None:
        recs[idx] = rec
    else:
        recs.append(rec)
    save_substitutions(recs)
    background_backup("subs_save")
    return jsonify({"ok": True, "record": rec})

@app.route("/api/substitutions/<rec_id>", methods=["DELETE"])
@login_required
def api_subs_delete(rec_id):
    recs = get_substitutions()
    new_recs = [r for r in recs if r.get("id") != rec_id]
    if len(new_recs) == len(recs):
        return jsonify({"error": "Record not found"}), 404
    save_substitutions(new_recs)
    return jsonify({"ok": True})


# ══════════════════════════════════════════════════════════════════════════════
# LOW-ATTENDANCE & ACADEMIC ALERTS
# ══════════════════════════════════════════════════════════════════════════════
def _compute_alerts(section_filter, from_dt, to_dt, att_threshold=75.0, exam="ALL", pass_mark=None):
    cfg = get_config()
    if pass_mark is None:
        pass_mark = int(cfg.get("pass_mark", 50))
    secs = get_sections() if (not section_filter or section_filter == "ALL") else [section_filter]
    exams_to_check = cfg.get("exams", ["CA1","CA2","CA3","Model"]) if exam == "ALL" else ([exam] if exam else [])

    alerts = []
    for sec in secs:
        rng = compute_range_data(sec, from_dt, to_dt)
        subs = get_subjects_for_section(sec)
        sub_list = subs if subs else [{"code": "", "name": "General"}]

        # Gather marks failures per student
        stud_fails = {}
        for ex in exams_to_check:
            for sub in sub_list:
                code = sub.get("code", "")
                sname = sub.get("name", "") or code
                md = _normalize_marks_data(load_json(marks_file(sec, ex, code), {}))
                tmax = md.get("max", 50)
                marks_map = md.get("marks", {})
                for sid, mrec in marks_map.items():
                    if not isinstance(mrec, dict):
                        continue
                    res = compute_mark_result(mrec, pass_mark, tmax)
                    if res.get("status") == "Fail":
                        stud_fails.setdefault(sid, []).append({
                            "exam": ex,
                            "code": code,
                            "name": sname,
                            "total": res.get("total"),
                            "max": 100,
                        })

        for row in rng.get("students", []):
            sid = row["id"]
            att_pct = row.get("comb_pct")
            fails = stud_fails.get(sid, [])
            reasons = []
            low_att = att_pct is not None and att_pct < att_threshold
            if low_att:
                reasons.append(f"Low Attendance ({att_pct}% < {att_threshold}%)")
            if fails:
                reasons.append(f"CA Arrear ({len(fails)} subject{'s' if len(fails)>1 else ''})")
            if not reasons:
                continue
            risk = "High" if (low_att and fails) or (att_pct is not None and att_pct < 60) or len(fails) >= 2 else "Medium"
            alerts.append({
                "id": sid,
                "name": row.get("name", ""),
                "section": sec,
                "att_pct": att_pct,
                "fn_pct": row.get("fn_pct"),
                "an_pct": row.get("an_pct"),
                "total_days": row.get("total_days", 0),
                "failed_subjects": fails,
                "reasons": reasons,
                "risk": risk,
            })
    alerts.sort(key=lambda x: (0 if x["risk"] == "High" else 1, x.get("att_pct") if x.get("att_pct") is not None else 999, x["section"], x["id"]))
    return alerts

@app.route("/api/alerts/summary")
@login_required
def api_alerts_summary():
    sec = request.args.get("section", "ALL").strip()
    from_dt = request.args.get("from", today()).strip()
    to_dt = request.args.get("to", today()).strip()
    try:
        att_thr = float(request.args.get("att_threshold", 75))
    except ValueError:
        att_thr = 75.0
    exam = request.args.get("exam", "ALL").strip()
    alerts = _compute_alerts(sec, from_dt, to_dt, att_thr, exam)
    return jsonify({
        "section": sec,
        "from": from_dt,
        "to": to_dt,
        "att_threshold": att_thr,
        "exam": exam,
        "total_flagged": len(alerts),
        "high_risk": sum(1 for a in alerts if a["risk"] == "High"),
        "alerts": alerts,
    })

@app.route("/api/alerts/export")
@login_required
def api_alerts_export():
    import openpyxl
    from openpyxl.styles import Font, PatternFill
    sec = request.args.get("section", "ALL").strip()
    from_dt = request.args.get("from", today()).strip()
    to_dt = request.args.get("to", today()).strip()
    try:
        att_thr = float(request.args.get("att_threshold", 75))
    except ValueError:
        att_thr = 75.0
    exam = request.args.get("exam", "ALL").strip()
    alerts = _compute_alerts(sec, from_dt, to_dt, att_thr, exam)

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Academic_Alerts"
    ws.append([f"Low-Attendance & Academic Alerts ({from_dt} to {to_dt})"])
    ws[1][0].font = Font(bold=True, size=13, color="16213E")
    headers = ["Register No", "Name", "Section", "Combined %", "FN %", "AN %", "Risk", "Alert Reasons", "Failed Subjects"]
    ws.append(headers)
    for cell in ws[2]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="16213E")
    for a in alerts:
        fails_txt = ", ".join(f"{f['exam']}:{f['code'] or f['name']}({f['total']})" for f in a["failed_subjects"]) or "—"
        ws.append([
            a["id"], a["name"], a["section"],
            f"{a['att_pct']}%" if a["att_pct"] is not None else "—",
            f"{a['fn_pct']}%" if a["fn_pct"] is not None else "—",
            f"{a['an_pct']}%" if a["an_pct"] is not None else "—",
            a["risk"], "; ".join(a["reasons"]), fails_txt
        ])
    for i, w in enumerate([16, 24, 12, 12, 10, 10, 10, 34, 34], 1):
        ws.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w
    buf = io.BytesIO(); wb.save(buf); buf.seek(0)
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", as_attachment=True, download_name=f"HIT_Alerts_{safe(sec)}.xlsx")

# ══════════════════════════════════════════════════════════════════════════════
#  IQAC (Internal Quality Assurance Cell) — File Allocation & Tracking
# ══════════════════════════════════════════════════════════════════════════════
IQAC_CATEGORIES = [
    "IQAC & Audits",
    "Timetable & Workload",
    "Faculty & HR",
    "Student Support & Mentoring",
    "Exams & Results",
    "Research & Publications",
    "Feedback & Governance",
    "Labs & Infrastructure",
    "Events & Clubs",
    "General / Academic",
]

IQAC_STATUSES = ["Pending", "In Progress", "Submitted", "Needs Revision", "Verified"]

# Pre-seeded from Department of Science and Humanities — List of File Incharges (2026-2027)
_IQAC_2026_2027_SEED = [
    (1, ["Dr.P.Jayachitra"], "IQAC FILE", "IQAC & Audits"),
    (1, ["Dr.P.Jayachitra"], "Course Committee meeting file", "Feedback & Governance"),

    (2, ["Mr.C.K.Manikandan"], "Student feedback file with action taken report analysis", "Feedback & Governance"),
    (2, ["Mr.C.K.Manikandan"], "Department Library", "Labs & Infrastructure"),
    (2, ["Mr.C.K.Manikandan"], "Academic Calendar", "General / Academic"),
    (2, ["Mr.C.K.Manikandan"], "Master attendance", "General / Academic"),

    (3, ["Mr.B.Anand", "Dr.V.Anbumannan"], "Time table file (Original and modified)", "Timetable & Workload"),
    (3, ["Mr.B.Anand", "Dr.V.Anbumannan"], "Fractional workload", "Timetable & Workload"),
    (3, ["Mr.B.Anand", "Dr.V.Anbumannan"], "Master time table", "Timetable & Workload"),
    (3, ["Mr.B.Anand", "Dr.V.Anbumannan"], "Subject allocation file", "Timetable & Workload"),
    (3, ["Mr.B.Anand", "Dr.V.Anbumannan"], "Individual time table", "Timetable & Workload"),
    (3, ["Mr.B.Anand", "Dr.V.Anbumannan"], "Interdisciplinary file", "Timetable & Workload"),

    (4, ["Dr.S.Arivumani"], "Bridge course file", "Student Support & Mentoring"),
    (4, ["Dr.S.Arivumani"], "Slow learners file for higher classes", "Student Support & Mentoring"),
    (4, ["Dr.S.Arivumani"], "Website updation for first year", "General / Academic"),

    (5, ["Dr.M.Jagannathan"], "Students warning and counseling file", "Student Support & Mentoring"),
    (5, ["Dr.M.Jagannathan"], "NCC, NSS, YRC file", "Events & Clubs"),
    (5, ["Dr.M.Jagannathan"], "Class Committee meeting file", "Feedback & Governance"),

    (6, ["Dr.S.Muthamizh Selvi"], "Students leave letters file", "Student Support & Mentoring"),
    (6, ["Dr.S.Muthamizh Selvi"], "Seminar attended and organized file", "Events & Clubs"),
    (6, ["Dr.S.Muthamizh Selvi"], "MOU file", "Feedback & Governance"),
    (6, ["Dr.S.Muthamizh Selvi"], "Industry Institute relationship", "Feedback & Governance"),
    (6, ["Dr.S.Muthamizh Selvi"], "Industry visit / Implant training & Internship", "Student Support & Mentoring"),
    (6, ["Dr.S.Muthamizh Selvi"], "Innovative teaching learning method", "General / Academic"),
    (6, ["Dr.S.Muthamizh Selvi"], "Master attendance", "General / Academic"),

    (7, ["Dr.V.Vijayalakshmi"], "Event organized file", "Events & Clubs"),
    (7, ["Dr.V.Vijayalakshmi"], "Content beyond Syllabus – Mapping with PEO, PO and PSO, CIS file", "General / Academic"),
    (7, ["Dr.V.Vijayalakshmi"], "NPTEL, MOOC, COURSERA Others", "General / Academic"),
    (7, ["Dr.V.Vijayalakshmi"], "Value added course", "General / Academic"),

    (8, ["Dr.P.Jayachitra", "Dr.K.Anupama", "Ms.M.Manimegalai"], "Student faculty ratio", "Faculty & HR"),
    (8, ["Dr.P.Jayachitra", "Dr.K.Anupama", "Ms.M.Manimegalai"], "Faculty retention and Faculty cadre", "Faculty & HR"),
    (8, ["Dr.P.Jayachitra", "Dr.K.Anupama", "Ms.M.Manimegalai"], "Faculty Qualification", "Faculty & HR"),
    (8, ["Dr.P.Jayachitra", "Dr.K.Anupama", "Ms.M.Manimegalai"], "Faculty pursuing and completed", "Faculty & HR"),
    (8, ["Dr.P.Jayachitra", "Dr.K.Anupama", "Ms.M.Manimegalai"], "PhD Guidance details", "Faculty & HR"),
    (8, ["Dr.P.Jayachitra", "Dr.K.Anupama", "Ms.M.Manimegalai"], "Faculty performance appraisal", "Faculty & HR"),
    (8, ["Dr.P.Jayachitra", "Dr.K.Anupama", "Ms.M.Manimegalai"], "Faculty profile", "Faculty & HR"),
    (8, ["Dr.P.Jayachitra", "Dr.K.Anupama", "Ms.M.Manimegalai"], "Service registers", "Faculty & HR"),
    (8, ["Dr.P.Jayachitra", "Dr.K.Anupama", "Ms.M.Manimegalai"], "Faculty and Non-teaching faculty profile", "Faculty & HR"),
    (8, ["Dr.P.Jayachitra", "Dr.K.Anupama", "Ms.M.Manimegalai"], "List of faculty along with qualification teaching first year courses", "Faculty & HR"),
    (8, ["Dr.P.Jayachitra", "Dr.K.Anupama", "Ms.M.Manimegalai"], "Anna university affiliation file in charge", "IQAC & Audits"),
    (8, ["Dr.P.Jayachitra", "Dr.K.Anupama", "Ms.M.Manimegalai"], "UHV file", "General / Academic"),

    (9, ["Dr.A.Nafila"], "Content beyond Syllabus – Mapping with PEO, PO and PSO, CIS file", "General / Academic"),
    (9, ["Dr.A.Nafila"], "Master attendance", "General / Academic"),
    (9, ["Dr.A.Nafila"], "Co-curricular and extracurricular activities", "Events & Clubs"),
    (9, ["Dr.A.Nafila"], "Student enrichment program file (Special lectures/workshop/seminar) with external experts", "Events & Clubs"),
    (9, ["Dr.A.Nafila"], "Tutor ward meeting file", "Student Support & Mentoring"),

    (10, ["Dr.D.Pradeek"], "Department Minutes of meeting file", "Feedback & Governance"),
    (10, ["Dr.D.Pradeek"], "Departmental clubs", "Events & Clubs"),
    (10, ["Dr.D.Pradeek"], "Conference attended file", "Research & Publications"),
    (10, ["Dr.D.Pradeek"], "Seminar attended and organized file", "Events & Clubs"),
    (10, ["Dr.D.Pradeek"], "Department Association file", "Events & Clubs"),
    (10, ["Dr.D.Pradeek"], "Semester wise Nominal Roll of Students", "General / Academic"),

    (11, ["Dr.J.Das"], "Department News letter", "Events & Clubs"),
    (11, ["Dr.J.Das"], "Tutor ward meeting file", "Student Support & Mentoring"),
    (11, ["Dr.J.Das"], "Anti-Ragging file", "Student Support & Mentoring"),
    (11, ["Dr.J.Das"], "Faculty interaction with outside world file", "Research & Publications"),

    (12, ["Dr.K.Sakthivel", "Dr.R.Sivakumar"], "Result analysis file (original and modified)", "Exams & Results"),
    (12, ["Dr.K.Sakthivel", "Dr.R.Sivakumar"], "Internal Exam and End semester Exam result copy", "Exams & Results"),
    (12, ["Dr.K.Sakthivel", "Dr.R.Sivakumar"], "Department Exam Cell Files", "Exams & Results"),
    (12, ["Dr.K.Sakthivel", "Dr.R.Sivakumar"], "Average Grade point (CGPA) (last 3 years data of students CGPA/percentage)", "Exams & Results"),
    (12, ["Dr.K.Sakthivel", "Dr.R.Sivakumar"], "Internal exam file (with uploaded marks)", "Exams & Results"),
    (12, ["Dr.K.Sakthivel", "Dr.R.Sivakumar"], "University Rank Holders", "Exams & Results"),
    (12, ["Dr.K.Sakthivel", "Dr.R.Sivakumar"], "Science club file", "Events & Clubs"),

    (13, ["Dr.V.Anbumannan"], "Course exit feed back", "Feedback & Governance"),
    (13, ["Dr.V.Anbumannan"], "Laboratory details - Layouts, software and hardware details, invoices, utilization register", "Labs & Infrastructure"),
    (13, ["Dr.V.Anbumannan"], "Students/Parents Affidative File", "Student Support & Mentoring"),
    (13, ["Dr.V.Anbumannan"], "Parents feedback file", "Feedback & Governance"),

    (14, ["Dr.P.Lalitha"], "Awards / Recognitions received by faculty and students", "Events & Clubs"),
    (14, ["Dr.P.Lalitha"], "Extracurricular activities of students (Paper presented, Workshop, Symposium, Events Participation)", "Events & Clubs"),
    (14, ["Dr.P.Lalitha"], "List of class rooms, faculty rooms and infrastructure file", "Labs & Infrastructure"),
    (14, ["Dr.P.Lalitha"], "Additional facilities created", "Labs & Infrastructure"),
    (14, ["Dr.P.Lalitha"], "Master attendance", "General / Academic"),

    (15, ["Dr.T.Anupriyanka"], "Faculty as members in a) National committees b) International Committees c) Editorial Boards, etc.", "Faculty & HR"),
    (15, ["Dr.T.Anupriyanka"], "Lab details", "Labs & Infrastructure"),
    (15, ["Dr.T.Anupriyanka"], "Master attendance", "General / Academic"),
    (15, ["Dr.T.Anupriyanka"], "Faculty FDP and Workshop attended file", "Faculty & HR"),

    (16, ["Mrs.J.Shoba"], "Audit files - Internal audit, ISO audit files", "IQAC & Audits"),
    (16, ["Mrs.J.Shoba"], "Quality of students admitted - Dote order", "IQAC & Audits"),
    (16, ["Mrs.J.Shoba"], "Department budget", "Feedback & Governance"),
    (16, ["Mrs.J.Shoba"], "Rubrics developed to validate the POs and PSOs", "IQAC & Audits"),
    (16, ["Mrs.J.Shoba"], "Vision and mission of the Department and Institute - Formulation", "IQAC & Audits"),
    (16, ["Mrs.J.Shoba"], "Diversity of Students", "IQAC & Audits"),

    (17, ["Mrs.S.Umarani"], "Slow learner file", "Student Support & Mentoring"),
    (17, ["Mrs.S.Umarani"], "Parents meeting file", "Feedback & Governance"),
    (17, ["Mrs.S.Umarani"], "Master attendance", "General / Academic"),
    (17, ["Mrs.S.Umarani"], "File of letters to parents", "Student Support & Mentoring"),

    (18, ["Mrs.S.Senthilnayaki"], "Tamil club file", "Events & Clubs"),
    (18, ["Mrs.S.Senthilnayaki"], "Master attendance", "General / Academic"),
    (18, ["Mrs.S.Senthilnayaki"], "Students/Parents Affidative File", "Student Support & Mentoring"),
    (18, ["Mrs.S.Senthilnayaki"], "Parents feedback file", "Feedback & Governance"),

    (19, ["Dr.V.Prabhu"], "Faculty Publications (Books, Patents, Research)", "Research & Publications"),
    (19, ["Dr.V.Prabhu"], "Research Lab", "Research & Publications"),
    (19, ["Dr.V.Prabhu"], "Research & Development", "Research & Publications"),
    (19, ["Dr.V.Prabhu"], "Publication of the Faculty with Details of SNIP, SJR, Impact Factor, H Index", "Research & Publications"),
    (19, ["Dr.V.Prabhu"], "Online course file in charge (Course completion certificates to be collected from faculties)", "General / Academic"),
    (19, ["Dr.V.Prabhu"], "Students receiving financial assistance from college, university, government or other agencies", "Student Support & Mentoring"),
]


def _iqac_now():
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M")


def _load_iqac():
    data = load_json(IQAC_FILE, None)
    if data is None or not isinstance(data, dict) or "items" not in data:
        now = _iqac_now()
        items = []
        for idx, (s_no, incharges, file_name, category) in enumerate(_IQAC_2026_2027_SEED, 1):
            items.append({
                "id": f"IQAC-{idx:03d}",
                "academic_year": "2026-2027",
                "s_no": s_no,
                "file_name": file_name,
                "category": category,
                "incharges": list(incharges),
                "status": "Pending",
                "due_date": "",
                "remarks": "",
                "links": [],
                "files": [],
                "updated_at": now,
                "updated_by": "System Seed",
                "history": [
                    {
                        "at": now,
                        "by": "System Seed",
                        "action": "Allocated",
                        "from_status": "",
                        "to_status": "Pending",
                        "note": "Initial allocation from Department of S&H 2026-2027 File Incharges list",
                    }
                ],
            })
        data = {
            "department": "DEPARTMENT OF SCIENCE AND HUMANITIES",
            "academic_years": ["2026-2027"],
            "items": items,
        }
        save_json(IQAC_FILE, data)
    return data


def _save_iqac(data):
    save_json(IQAC_FILE, data)


def _iqac_find(data, fid):
    for it in data.get("items", []):
        if it.get("id") == fid:
            return it
    return None


def _iqac_actor(req_data=None):
    base = session.get("name") or session.get("user") or "User"
    if req_data and isinstance(req_data, dict):
        actor = str(req_data.get("actor_name") or "").strip()
        if actor:
            return f"{actor} ({base})" if actor.lower() != base.lower() else actor
    return base


@app.route("/api/iqac/files", methods=["GET"])
@login_required
def api_iqac_list():
    data = _load_iqac()
    year = request.args.get("year", "").strip()
    items = data.get("items", [])
    if year and year != "ALL":
        items = [i for i in items if i.get("academic_year") == year]

    # Collect faculty names from staff.json + IQAC incharges
    staff_list = load_json(STAFF_FILE, [])
    staff_names = set()
    for s in staff_list:
        n = (s.get("name") or "").strip()
        if n:
            staff_names.add(n)
    for it in data.get("items", []):
        for inc in it.get("incharges", []):
            if inc.strip():
                staff_names.add(inc.strip())

    return jsonify({
        "department": data.get("department", "DEPARTMENT OF SCIENCE AND HUMANITIES"),
        "academic_years": data.get("academic_years", ["2026-2027"]),
        "categories": IQAC_CATEGORIES,
        "statuses": IQAC_STATUSES,
        "staff_names": sorted(staff_names, key=lambda x: x.lower()),
        "items": items,
    })


@app.route("/api/iqac/files", methods=["POST"])
@admin_required
def api_iqac_create():
    body = request.get_json(force=True) or {}
    file_name = (body.get("file_name") or "").strip()
    if not file_name:
        return jsonify({"error": "File name is required"}), 400
    incharges = [str(x).strip() for x in (body.get("incharges") or []) if str(x).strip()]
    if not incharges:
        return jsonify({"error": "At least one faculty incharge is required"}), 400
    year = (body.get("academic_year") or "2026-2027").strip()
    try:
        s_no = int(body.get("s_no") or 0)
    except (TypeError, ValueError):
        s_no = 0

    data = _load_iqac()
    if year not in data["academic_years"]:
        data["academic_years"].append(year)
    if s_no <= 0:
        existing_snos = [int(i.get("s_no") or 0) for i in data["items"] if i.get("academic_year") == year]
        s_no = (max(existing_snos) + 1) if existing_snos else 1

    fid = f"IQAC-{uuid.uuid4().hex[:8].upper()}"
    now = _iqac_now()
    actor = _iqac_actor(body)
    new_item = {
        "id": fid,
        "academic_year": year,
        "s_no": s_no,
        "file_name": file_name,
        "category": (body.get("category") or "General / Academic").strip(),
        "incharges": incharges,
        "status": "Pending",
        "due_date": (body.get("due_date") or "").strip(),
        "remarks": (body.get("remarks") or "").strip(),
        "links": [],
        "files": [],
        "updated_at": now,
        "updated_by": actor,
        "history": [
            {
                "at": now,
                "by": actor,
                "action": "Allocated",
                "from_status": "",
                "to_status": "Pending",
                "note": f"Assigned to {', '.join(incharges)}",
            }
        ],
    }
    data["items"].append(new_item)
    _save_iqac(data)
    return jsonify({"ok": True, "item": new_item})


@app.route("/api/iqac/files/<fid>", methods=["PUT"])
@admin_required
def api_iqac_edit(fid):
    body = request.get_json(force=True) or {}
    data = _load_iqac()
    it = _iqac_find(data, fid)
    if not it:
        return jsonify({"error": "Allocation not found"}), 404

    file_name = (body.get("file_name") or it["file_name"]).strip()
    incharges = [str(x).strip() for x in (body.get("incharges") if "incharges" in body else it["incharges"]) if str(x).strip()]
    if not file_name or not incharges:
        return jsonify({"error": "File name and at least one incharge are required"}), 400

    try:
        s_no = int(body.get("s_no", it["s_no"]))
    except (TypeError, ValueError):
        s_no = it["s_no"]

    year = (body.get("academic_year") or it["academic_year"]).strip()
    if year not in data["academic_years"]:
        data["academic_years"].append(year)

    now = _iqac_now()
    actor = _iqac_actor(body)
    it["s_no"] = s_no
    it["academic_year"] = year
    it["file_name"] = file_name
    it["category"] = (body.get("category") or it["category"]).strip()
    it["incharges"] = incharges
    if "due_date" in body:
        it["due_date"] = (body.get("due_date") or "").strip()
    it["updated_at"] = now
    it["updated_by"] = actor
    it.setdefault("history", []).insert(0, {
        "at": now,
        "by": actor,
        "action": "Edited Allocation",
        "from_status": it["status"],
        "to_status": it["status"],
        "note": f"S.No {s_no} | Incharges: {', '.join(incharges)}",
    })
    _save_iqac(data)
    return jsonify({"ok": True, "item": it})


@app.route("/api/iqac/files/<fid>", methods=["DELETE"])
@admin_required
def api_iqac_delete(fid):
    data = _load_iqac()
    before = len(data["items"])
    data["items"] = [i for i in data["items"] if i.get("id") != fid]
    if len(data["items"]) == before:
        return jsonify({"error": "Allocation not found"}), 404
    blob_delete_prefix(f"iqac/{fid}/")
    _save_iqac(data)
    return jsonify({"ok": True})


@app.route("/api/iqac/files/<fid>/update", methods=["POST"])
@login_required
def api_iqac_update_status(fid):
    body = request.get_json(force=True) or {}
    data = _load_iqac()
    it = _iqac_find(data, fid)
    if not it:
        return jsonify({"error": "Allocation not found"}), 404

    new_status = (body.get("status") or it["status"]).strip()
    if new_status not in IQAC_STATUSES:
        return jsonify({"error": "Invalid status"}), 400
    if session.get("role") != "admin" and new_status in ("Verified", "Needs Revision"):
        return jsonify({"error": "Only IQAC Coordinator / Admin can Verify or Request Revision"}), 403

    remarks = (body.get("remarks") if "remarks" in body else it.get("remarks", "")).strip()
    old_status = it.get("status", "Pending")
    now = _iqac_now()
    actor = _iqac_actor(body)

    it["status"] = new_status
    it["remarks"] = remarks
    it["updated_at"] = now
    it["updated_by"] = actor
    action = "Status Updated" if new_status != old_status else "Remarks Updated"
    if new_status == "Verified" and old_status != "Verified":
        action = "Verified by IQAC"
    elif new_status == "Needs Revision" and old_status != "Needs Revision":
        action = "Revision Requested"

    it.setdefault("history", []).insert(0, {
        "at": now,
        "by": actor,
        "action": action,
        "from_status": old_status,
        "to_status": new_status,
        "note": remarks or "—",
    })
    _save_iqac(data)
    return jsonify({"ok": True, "item": it})


@app.route("/api/iqac/files/<fid>/upload", methods=["POST"])
@login_required
def api_iqac_upload(fid):
    data = _load_iqac()
    it = _iqac_find(data, fid)
    if not it:
        return jsonify({"error": "Allocation not found"}), 404
    if "file" not in request.files:
        return jsonify({"error": "No file selected"}), 400
    f = request.files["file"]
    if not f.filename:
        return jsonify({"error": "Empty filename"}), 400
    raw = f.read()
    if len(raw) > 15 * 1024 * 1024:
        return jsonify({"error": "File exceeds 15 MB limit"}), 400

    blob_id = uuid.uuid4().hex[:10]
    blob_key = f"iqac/{fid}/{blob_id}"
    ctype = f.mimetype or "application/octet-stream"
    blob_set(blob_key, raw, ctype)

    actor_name = (request.form.get("actor_name") or "").strip()
    actor = _iqac_actor({"actor_name": actor_name})
    now = _iqac_now()
    meta = {
        "id": blob_id,
        "name": f.filename,
        "size": len(raw),
        "content_type": ctype,
        "uploaded_by": actor,
        "uploaded_at": now,
    }
    it.setdefault("files", []).append(meta)
    it["updated_at"] = now
    it["updated_by"] = actor
    it.setdefault("history", []).insert(0, {
        "at": now,
        "by": actor,
        "action": "File Uploaded",
        "from_status": it["status"],
        "to_status": it["status"],
        "note": f"Uploaded {f.filename} ({round(len(raw)/1024, 1)} KB)",
    })
    _save_iqac(data)
    return jsonify({"ok": True, "file": meta, "item": it})


@app.route("/api/iqac/files/<fid>/download/<blob_id>", methods=["GET"])
@login_required
def api_iqac_download(fid, blob_id):
    data = _load_iqac()
    it = _iqac_find(data, fid)
    if not it:
        return jsonify({"error": "Allocation not found"}), 404
    meta = next((m for m in it.get("files", []) if m.get("id") == blob_id), None)
    res = blob_get(f"iqac/{fid}/{blob_id}")
    if not res:
        return jsonify({"error": "File not found"}), 404
    raw, ctype = res
    fname = meta.get("name", f"iqac_{blob_id}") if meta else f"iqac_{blob_id}"
    return send_file(
        io.BytesIO(raw),
        mimetype=ctype or "application/octet-stream",
        as_attachment=True,
        download_name=fname,
    )


@app.route("/api/iqac/files/<fid>/attachment/<blob_id>", methods=["DELETE"])
@login_required
def api_iqac_delete_attachment(fid, blob_id):
    data = _load_iqac()
    it = _iqac_find(data, fid)
    if not it:
        return jsonify({"error": "Allocation not found"}), 404
    before = len(it.get("files", []))
    removed = next((m for m in it.get("files", []) if m.get("id") == blob_id), None)
    it["files"] = [m for m in it.get("files", []) if m.get("id") != blob_id]
    if len(it["files"]) == before:
        return jsonify({"error": "Attachment not found"}), 404
    blob_delete(f"iqac/{fid}/{blob_id}")
    now = _iqac_now()
    actor = _iqac_actor()
    it["updated_at"] = now
    it["updated_by"] = actor
    it.setdefault("history", []).insert(0, {
        "at": now,
        "by": actor,
        "action": "Attachment Removed",
        "from_status": it["status"],
        "to_status": it["status"],
        "note": f"Removed {removed.get('name', blob_id) if removed else blob_id}",
    })
    _save_iqac(data)
    return jsonify({"ok": True, "item": it})


@app.route("/api/iqac/files/<fid>/link", methods=["POST"])
@login_required
def api_iqac_add_link(fid):
    body = request.get_json(force=True) or {}
    url = (body.get("url") or "").strip()
    title = (body.get("title") or "").strip() or "Document Link"
    if not url or not (url.startswith("http://") or url.startswith("https://")):
        return jsonify({"error": "Valid http:// or https:// URL is required"}), 400
    data = _load_iqac()
    it = _iqac_find(data, fid)
    if not it:
        return jsonify({"error": "Allocation not found"}), 404
    now = _iqac_now()
    actor = _iqac_actor(body)
    it.setdefault("links", []).append({
        "title": title,
        "url": url,
        "added_by": actor,
        "added_at": now,
    })
    it["updated_at"] = now
    it["updated_by"] = actor
    it.setdefault("history", []).insert(0, {
        "at": now,
        "by": actor,
        "action": "Link Added",
        "from_status": it["status"],
        "to_status": it["status"],
        "note": f"{title}: {url}",
    })
    _save_iqac(data)
    return jsonify({"ok": True, "item": it})


@app.route("/api/iqac/files/<fid>/link/<int:idx>", methods=["DELETE"])
@login_required
def api_iqac_delete_link(fid, idx):
    data = _load_iqac()
    it = _iqac_find(data, fid)
    if not it:
        return jsonify({"error": "Allocation not found"}), 404
    links = it.get("links", [])
    if idx < 0 or idx >= len(links):
        return jsonify({"error": "Link not found"}), 404
    removed = links.pop(idx)
    now = _iqac_now()
    actor = _iqac_actor()
    it["updated_at"] = now
    it["updated_by"] = actor
    it.setdefault("history", []).insert(0, {
        "at": now,
        "by": actor,
        "action": "Link Removed",
        "from_status": it["status"],
        "to_status": it["status"],
        "note": f"Removed link: {removed.get('title', '')}",
    })
    _save_iqac(data)
    return jsonify({"ok": True, "item": it})


@app.route("/api/iqac/bulk-due-date", methods=["POST"])
@admin_required
def api_iqac_bulk_due_date():
    body = request.get_json(force=True) or {}
    due_date = (body.get("due_date") or "").strip()
    ids = set(body.get("ids") or [])
    year = (body.get("academic_year") or "").strip()
    data = _load_iqac()
    now = _iqac_now()
    actor = _iqac_actor(body)
    count = 0
    for it in data["items"]:
        if ids and it["id"] not in ids:
            continue
        if year and year != "ALL" and it.get("academic_year") != year:
            continue
        it["due_date"] = due_date
        it["updated_at"] = now
        it["updated_by"] = actor
        count += 1
    _save_iqac(data)
    return jsonify({"ok": True, "updated": count})


@app.route("/api/iqac/clone-year", methods=["POST"])
@admin_required
def api_iqac_clone_year():
    body = request.get_json(force=True) or {}
    from_year = (body.get("from_year") or "").strip()
    to_year = (body.get("to_year") or "").strip()
    if not from_year or not to_year or from_year == to_year:
        return jsonify({"error": "Provide distinct source and target academic years"}), 400
    data = _load_iqac()
    src = [i for i in data["items"] if i.get("academic_year") == from_year]
    if not src:
        return jsonify({"error": f"No allocations found for {from_year}"}), 404
    if any(i.get("academic_year") == to_year for i in data["items"]):
        return jsonify({"error": f"Allocations already exist for {to_year}"}), 400
    now = _iqac_now()
    actor = _iqac_actor(body)
    for it in src:
        data["items"].append({
            "id": f"IQAC-{uuid.uuid4().hex[:8].upper()}",
            "academic_year": to_year,
            "s_no": it["s_no"],
            "file_name": it["file_name"],
            "category": it["category"],
            "incharges": list(it["incharges"]),
            "status": "Pending",
            "due_date": "",
            "remarks": "",
            "links": [],
            "files": [],
            "updated_at": now,
            "updated_by": actor,
            "history": [
                {
                    "at": now,
                    "by": actor,
                    "action": "Cloned",
                    "from_status": "",
                    "to_status": "Pending",
                    "note": f"Cloned from {from_year}",
                }
            ],
        })
    if to_year not in data["academic_years"]:
        data["academic_years"].append(to_year)
    _save_iqac(data)
    return jsonify({"ok": True, "cloned": len(src), "to_year": to_year})


@app.route("/api/iqac/export/excel", methods=["GET"])
@login_required
def api_iqac_export_excel():
    import openpyxl
    from openpyxl.styles import Font, PatternFill, Alignment

    year = request.args.get("year", "2026-2027").strip()
    data = _load_iqac()
    items = [i for i in data.get("items", []) if year == "ALL" or i.get("academic_year") == year]
    items.sort(key=lambda x: (int(x.get("s_no") or 0), x.get("id") or ""))

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "IQAC_File_Status"
    ws.append([f"HINDUSTHAN INSTITUTE OF TECHNOLOGY — {data.get('department', 'DEPARTMENT OF SCIENCE AND HUMANITIES')}"])
    ws.append([f"IQAC LIST OF FILE INCHARGES & STATUS ({year})"])
    ws[1][0].font = Font(bold=True, size=13, color="16213E")
    ws[2][0].font = Font(bold=True, size=11, color="16213E")

    headers = ["S.No", "ID", "Academic Year", "Name of the Faculty", "File Allotted", "Category", "Status", "Due Date", "Files/Links", "Last Updated", "Updated By", "Remarks"]
    ws.append(headers)
    for cell in ws[3]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="16213E")
        cell.alignment = Alignment(horizontal="center", vertical="center")

    for it in items:
        att_cnt = len(it.get("files", [])) + len(it.get("links", []))
        ws.append([
            it.get("s_no", ""),
            it.get("id", ""),
            it.get("academic_year", ""),
            ", ".join(it.get("incharges", [])),
            it.get("file_name", ""),
            it.get("category", ""),
            it.get("status", "Pending"),
            it.get("due_date", "") or "—",
            att_cnt,
            it.get("updated_at", "") or "—",
            it.get("updated_by", "") or "—",
            it.get("remarks", "") or "—",
        ])

    for i, w in enumerate([7, 13, 14, 34, 48, 24, 15, 13, 12, 18, 20, 36], 1):
        ws.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    # Sheet 2: Faculty-wise Completion Summary
    ws2 = wb.create_sheet("Faculty_Summary")
    ws2.append([f"IQAC Faculty-wise Completion Summary ({year})"])
    ws2[1][0].font = Font(bold=True, size=12, color="16213E")
    ws2.append(["Faculty Name", "Total Allotted", "Pending", "In Progress", "Submitted", "Needs Revision", "Verified", "Completion %"])
    for cell in ws2[2]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="16213E")

    fac_stats = {}
    for it in items:
        st = it.get("status", "Pending")
        for fac in it.get("incharges", []):
            d = fac_stats.setdefault(fac, {"total": 0, "Pending": 0, "In Progress": 0, "Submitted": 0, "Needs Revision": 0, "Verified": 0})
            d["total"] += 1
            if st in d:
                d[st] += 1
    for fac in sorted(fac_stats.keys(), key=lambda x: x.lower()):
        d = fac_stats[fac]
        done = d["Submitted"] + d["Verified"]
        pct = round(done * 100.0 / d["total"], 1) if d["total"] else 0.0
        ws2.append([fac, d["total"], d["Pending"], d["In Progress"], d["Submitted"], d["Needs Revision"], d["Verified"], f"{pct}%"])
    for i, w in enumerate([30, 14, 12, 13, 12, 16, 12, 14], 1):
        ws2.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return send_file(
        buf,
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        as_attachment=True,
        download_name=f"HIT_IQAC_Files_{safe(year)}.xlsx",
    )


# ══════════════════════════════════════════════════════════════════════════════
#  HR — Faculty Recruitment (Science & Humanities: English, Tamil, Maths, Chem, Phy)
# ══════════════════════════════════════════════════════════════════════════════
HR_DISCIPLINES = ["English", "Tamil", "Mathematics", "Chemistry", "Physics"]
HR_DESIGNATIONS = [
    "Assistant Professor",
    "Associate Professor",
    "Professor",
    "Teaching Fellow",
    "Lab Assistant",
]
HR_STAGES = [
    "Applied",
    "Shortlisted",
    "Interview / Demo Scheduled",
    "Selected",
    "Offer Issued",
    "Joined",
    "On Hold",
    "Rejected",
    "Withdrawn",
]
HR_RECOMMENDATIONS = [
    "",
    "Strongly Recommended",
    "Recommended",
    "Reserve / Waitlist",
    "Not Recommended",
]

HR_INSTITUTION = {
    "trust": "Hindusthan Educational & Charitable Trust",
    "college": "Hindusthan Institute of Technology",
    "address": "Valley Campus, Othakkalmandapam Post, Coimbatore – 641032",
    "department": "Department of Science and Humanities (S&H)",
}


def _hr_now():
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M")


def _load_hr():
    data = load_json(HR_FILE, None)
    if data is None or not isinstance(data, dict) or "vacancies" not in data:
        now = _hr_now()
        vacancies = []
        for idx, disc in enumerate(HR_DISCIPLINES, 1):
            vacancies.append({
                "id": f"VAC-{idx:03d}",
                "academic_year": "2026-2027",
                "discipline": disc,
                "designation": "Assistant Professor",
                "posts": 1,
                "qualification_req": f"M.A./M.Sc. in {disc} with NET/SET/Ph.D. as per AICTE / Anna University norms",
                "specialization": "",
                "target_date": "",
                "status": "Open",
                "notes": "",
                "created_at": now,
            })
        data = {
            "vacancies": vacancies,
            "candidates": [],
        }
        save_json(HR_FILE, data)
    return data


def _save_hr(data):
    save_json(HR_FILE, data)


def _hr_find_vacancy(data, vid):
    return next((v for v in data.get("vacancies", []) if v.get("id") == vid), None)


def _hr_find_candidate(data, cid):
    return next((c for c in data.get("candidates", []) if c.get("id") == cid), None)


def _hr_actor():
    return session.get("name") or session.get("user") or "User"


@app.route("/api/hr/data", methods=["GET"])
@login_required
def api_hr_data():
    data = _load_hr()
    return jsonify({
        "institution": HR_INSTITUTION,
        "disciplines": HR_DISCIPLINES,
        "designations": HR_DESIGNATIONS,
        "stages": HR_STAGES,
        "recommendations": HR_RECOMMENDATIONS,
        "vacancies": data.get("vacancies", []),
        "candidates": data.get("candidates", []),
    })


@app.route("/api/hr/vacancies", methods=["POST"])
@admin_required
def api_hr_vacancy_create():
    b = request.get_json(force=True) or {}
    disc = (b.get("discipline") or "").strip()
    if disc not in HR_DISCIPLINES:
        return jsonify({"error": "Invalid S&H discipline"}), 400
    try:
        posts = max(1, int(b.get("posts") or 1))
    except (TypeError, ValueError):
        posts = 1
    data = _load_hr()
    vac = {
        "id": f"VAC-{uuid.uuid4().hex[:6].upper()}",
        "academic_year": (b.get("academic_year") or "2026-2027").strip(),
        "discipline": disc,
        "designation": (b.get("designation") or "Assistant Professor").strip(),
        "posts": posts,
        "qualification_req": (b.get("qualification_req") or "").strip(),
        "specialization": (b.get("specialization") or "").strip(),
        "target_date": (b.get("target_date") or "").strip(),
        "status": (b.get("status") or "Open").strip(),
        "notes": (b.get("notes") or "").strip(),
        "created_at": _hr_now(),
    }
    data["vacancies"].append(vac)
    _save_hr(data)
    return jsonify({"ok": True, "vacancy": vac})


@app.route("/api/hr/vacancies/<vid>", methods=["PUT"])
@admin_required
def api_hr_vacancy_edit(vid):
    b = request.get_json(force=True) or {}
    data = _load_hr()
    vac = _hr_find_vacancy(data, vid)
    if not vac:
        return jsonify({"error": "Vacancy not found"}), 404
    if "discipline" in b and b["discipline"] in HR_DISCIPLINES:
        vac["discipline"] = b["discipline"]
    if "designation" in b:
        vac["designation"] = (b.get("designation") or vac["designation"]).strip()
    if "posts" in b:
        try:
            vac["posts"] = max(1, int(b.get("posts") or 1))
        except (TypeError, ValueError):
            pass
    for k in ("academic_year", "qualification_req", "specialization", "target_date", "status", "notes"):
        if k in b:
            vac[k] = (b.get(k) or "").strip()
    _save_hr(data)
    return jsonify({"ok": True, "vacancy": vac})


@app.route("/api/hr/vacancies/<vid>", methods=["DELETE"])
@admin_required
def api_hr_vacancy_delete(vid):
    data = _load_hr()
    before = len(data["vacancies"])
    data["vacancies"] = [v for v in data["vacancies"] if v.get("id") != vid]
    if len(data["vacancies"]) == before:
        return jsonify({"error": "Vacancy not found"}), 404
    _save_hr(data)
    return jsonify({"ok": True})


@app.route("/api/hr/candidates", methods=["POST"])
@login_required
def api_hr_candidate_create():
    b = request.get_json(force=True) or {}
    name = (b.get("name") or "").strip()
    disc = (b.get("discipline") or "").strip()
    if not name or disc not in HR_DISCIPLINES:
        return jsonify({"error": "Candidate name and valid S&H discipline are required"}), 400
    stage = (b.get("stage") or "Applied").strip()
    if stage not in HR_STAGES:
        stage = "Applied"
    now = _hr_now()
    actor = _hr_actor()
    cand = {
        "id": f"CAN-{uuid.uuid4().hex[:7].upper()}",
        "vacancy_id": (b.get("vacancy_id") or "").strip(),
        "name": name,
        "discipline": disc,
        "designation": (b.get("designation") or "Assistant Professor").strip(),
        "qualification": (b.get("qualification") or "").strip(),
        "net_set_phd": (b.get("net_set_phd") or "").strip(),
        "specialization": (b.get("specialization") or "").strip(),
        "experience_years": (b.get("experience_years") or "").strip(),
        "publications": (b.get("publications") or "").strip(),
        "current_org": (b.get("current_org") or "").strip(),
        "expected_pay": (b.get("expected_pay") or "").strip(),
        "notice_period": (b.get("notice_period") or "").strip(),
        "phone": (b.get("phone") or "").strip(),
        "email": (b.get("email") or "").strip(),
        "city": (b.get("city") or "").strip(),
        "stage": stage,
        "interview_date": (b.get("interview_date") or "").strip(),
        "interview_time": (b.get("interview_time") or "").strip(),
        "interview_mode": (b.get("interview_mode") or "In-Person (Valley Campus)").strip(),
        "panel_members": (b.get("panel_members") or "").strip(),
        "scores": {"subject": 0, "demo": 0, "research": 0, "attitude": 0, "total": 0},
        "recommendation": "",
        "remarks": (b.get("remarks") or "").strip(),
        "resume_link": (b.get("resume_link") or "").strip(),
        "files": [],
        "onboarded": False,
        "staff_id": "",
        "joining_date": (b.get("joining_date") or "").strip(),
        "offered_pay": (b.get("offered_pay") or "").strip(),
        "created_at": now,
        "updated_at": now,
        "updated_by": actor,
        "history": [
            {"at": now, "by": actor, "action": "Candidate Added", "stage": stage, "note": f"Applied for {disc}"}
        ],
    }
    data = _load_hr()
    data["candidates"].append(cand)
    _save_hr(data)
    return jsonify({"ok": True, "candidate": cand})


@app.route("/api/hr/candidates/<cid>", methods=["PUT"])
@login_required
def api_hr_candidate_update(cid):
    b = request.get_json(force=True) or {}
    data = _load_hr()
    cand = _hr_find_candidate(data, cid)
    if not cand:
        return jsonify({"error": "Candidate not found"}), 404

    old_stage = cand.get("stage", "Applied")
    for k in (
        "vacancy_id", "name", "designation", "qualification", "net_set_phd",
        "specialization", "experience_years", "publications", "current_org",
        "expected_pay", "notice_period", "phone", "email", "city",
        "interview_date", "interview_time", "interview_mode", "panel_members",
        "recommendation", "remarks", "resume_link", "joining_date", "offered_pay"
    ):
        if k in b:
            cand[k] = (b.get(k) or "").strip()

    if "discipline" in b and b["discipline"] in HR_DISCIPLINES:
        cand["discipline"] = b["discipline"]

    if "stage" in b and b["stage"] in HR_STAGES:
        cand["stage"] = b["stage"]

    if "scores" in b and isinstance(b["scores"], dict):
        sc = b["scores"]
        def _num(val):
            try:
                return max(0.0, min(10.0, float(val or 0)))
            except (TypeError, ValueError):
                return 0.0
        s_sub = _num(sc.get("subject"))
        s_dem = _num(sc.get("demo"))
        s_res = _num(sc.get("research"))
        s_att = _num(sc.get("attitude"))
        cand["scores"] = {
            "subject": s_sub,
            "demo": s_dem,
            "research": s_res,
            "attitude": s_att,
            "total": round(s_sub + s_dem + s_res + s_att, 1),
        }

    now = _hr_now()
    actor = _hr_actor()
    cand["updated_at"] = now
    cand["updated_by"] = actor
    new_stage = cand["stage"]
    action = f"Stage: {old_stage} → {new_stage}" if new_stage != old_stage else "Profile / Evaluation Updated"
    cand.setdefault("history", []).insert(0, {
        "at": now,
        "by": actor,
        "action": action,
        "stage": new_stage,
        "note": cand.get("remarks") or "—",
    })
    _save_hr(data)
    return jsonify({"ok": True, "candidate": cand})


@app.route("/api/hr/candidates/<cid>", methods=["DELETE"])
@admin_required
def api_hr_candidate_delete(cid):
    data = _load_hr()
    before = len(data["candidates"])
    data["candidates"] = [c for c in data["candidates"] if c.get("id") != cid]
    if len(data["candidates"]) == before:
        return jsonify({"error": "Candidate not found"}), 404
    blob_delete_prefix(f"hr/{cid}/")
    _save_hr(data)
    return jsonify({"ok": True})


@app.route("/api/hr/candidates/<cid>/upload", methods=["POST"])
@login_required
def api_hr_candidate_upload(cid):
    data = _load_hr()
    cand = _hr_find_candidate(data, cid)
    if not cand:
        return jsonify({"error": "Candidate not found"}), 404
    if "file" not in request.files:
        return jsonify({"error": "No file selected"}), 400
    f = request.files["file"]
    if not f.filename:
        return jsonify({"error": "Empty filename"}), 400
    raw = f.read()
    if len(raw) > 15 * 1024 * 1024:
        return jsonify({"error": "File exceeds 15 MB limit"}), 400

    blob_id = uuid.uuid4().hex[:10]
    ctype = f.mimetype or "application/octet-stream"
    blob_set(f"hr/{cid}/{blob_id}", raw, ctype)
    now = _hr_now()
    actor = _hr_actor()
    doc_type = (request.form.get("doc_type") or "Resume / Document").strip()
    meta = {
        "id": blob_id,
        "name": f.filename,
        "doc_type": doc_type,
        "size": len(raw),
        "uploaded_by": actor,
        "uploaded_at": now,
    }
    cand.setdefault("files", []).append(meta)
    cand["updated_at"] = now
    cand["updated_by"] = actor
    cand.setdefault("history", []).insert(0, {
        "at": now,
        "by": actor,
        "action": "Document Uploaded",
        "stage": cand["stage"],
        "note": f"{doc_type}: {f.filename}",
    })
    _save_hr(data)
    return jsonify({"ok": True, "file": meta, "candidate": cand})


@app.route("/api/hr/candidates/<cid>/download/<blob_id>", methods=["GET"])
@login_required
def api_hr_candidate_download(cid, blob_id):
    data = _load_hr()
    cand = _hr_find_candidate(data, cid)
    if not cand:
        return jsonify({"error": "Candidate not found"}), 404
    meta = next((m for m in cand.get("files", []) if m.get("id") == blob_id), None)
    res = blob_get(f"hr/{cid}/{blob_id}")
    if not res:
        return jsonify({"error": "File not found"}), 404
    raw, ctype = res
    fname = meta.get("name", f"hr_{blob_id}") if meta else f"hr_{blob_id}"
    return send_file(io.BytesIO(raw), mimetype=ctype or "application/octet-stream", as_attachment=True, download_name=fname)


@app.route("/api/hr/candidates/<cid>/attachment/<blob_id>", methods=["DELETE"])
@login_required
def api_hr_candidate_del_att(cid, blob_id):
    data = _load_hr()
    cand = _hr_find_candidate(data, cid)
    if not cand:
        return jsonify({"error": "Candidate not found"}), 404
    before = len(cand.get("files", []))
    cand["files"] = [m for m in cand.get("files", []) if m.get("id") != blob_id]
    if len(cand["files"]) == before:
        return jsonify({"error": "Attachment not found"}), 404
    blob_delete(f"hr/{cid}/{blob_id}")
    _save_hr(data)
    return jsonify({"ok": True, "candidate": cand})


@app.route("/api/hr/candidates/<cid>/onboard", methods=["POST"])
@admin_required
def api_hr_onboard(cid):
    b = request.get_json(force=True) or {}
    staff_code = (b.get("staff_code") or "").strip().upper()
    if not staff_code:
        return jsonify({"error": "Staff Code is required to onboard into Staff Database"}), 400

    data = _load_hr()
    cand = _hr_find_candidate(data, cid)
    if not cand:
        return jsonify({"error": "Candidate not found"}), 404

    staff = get_staff_list()
    if any((s.get("staff_code") or "").upper() == staff_code for s in staff):
        return jsonify({"error": f"Staff Code '{staff_code}' already exists in Staff Database"}), 400

    sid = f"stf_{uuid.uuid4().hex[:8]}"
    qual = cand.get("qualification") or ""
    if cand.get("net_set_phd"):
        qual = f"{qual} ({cand['net_set_phd']})".strip() if qual else cand["net_set_phd"]
    rec = {
        "id": sid,
        "staff_code": staff_code,
        "name": cand["name"],
        "department": "S&H",
        "designation": cand.get("designation") or "Assistant Professor",
        "qualification": qual,
        "email": cand.get("email") or "",
        "phone": cand.get("phone") or "",
        "joining_date": (b.get("joining_date") or cand.get("joining_date") or today()).strip(),
        "advisor_section": "",
        "subjects": [cand["discipline"]],
        "status": "Active",
    }
    staff.append(rec)
    save_staff_list(staff)
    background_backup("hr_onboard")

    now = _hr_now()
    actor = _hr_actor()
    cand["onboarded"] = True
    cand["staff_id"] = sid
    cand["stage"] = "Joined"
    cand["joining_date"] = rec["joining_date"]
    cand["updated_at"] = now
    cand["updated_by"] = actor
    cand.setdefault("history", []).insert(0, {
        "at": now,
        "by": actor,
        "action": "Onboarded to Staff Database",
        "stage": "Joined",
        "note": f"Created Staff record {staff_code} (S&H - {cand['discipline']})",
    })
    _save_hr(data)
    return jsonify({"ok": True, "candidate": cand, "staff": rec})


@app.route("/api/hr/export/excel", methods=["GET"])
@login_required
def api_hr_export_excel():
    import openpyxl
    from openpyxl.styles import Font, PatternFill, Alignment

    data = _load_hr()
    wb = openpyxl.Workbook()

    # Sheet 1: Vacancies
    ws1 = wb.active
    ws1.title = "S&H_Vacancies"
    ws1.append([f"{HR_INSTITUTION['college']} ({HR_INSTITUTION['address']})"])
    ws1.append([f"{HR_INSTITUTION['trust']} — {HR_INSTITUTION['department']} Recruitment"])
    ws1[1][0].font = Font(bold=True, size=13, color="16213E")
    ws1[2][0].font = Font(bold=True, size=11, color="16213E")
    ws1.append(["Vacancy ID", "Academic Year", "Discipline", "Designation", "Posts", "Qualification Required", "Specialization", "Target Date", "Status"])
    for cell in ws1[3]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="16213E")
    for v in data.get("vacancies", []):
        ws1.append([v.get("id"), v.get("academic_year"), v.get("discipline"), v.get("designation"), v.get("posts"), v.get("qualification_req"), v.get("specialization"), v.get("target_date") or "—", v.get("status")])
    for i, w in enumerate([12, 14, 15, 22, 8, 42, 22, 13, 12], 1):
        ws1.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    # Sheet 2: Candidates & Scores
    ws2 = wb.create_sheet("Candidates_&_Scores")
    ws2.append(["Candidate ID", "Name", "Discipline", "Designation", "Qualification", "NET/SET/PhD", "Exp (Yrs)", "Phone", "Email", "Stage", "Interview Date", "Panel", "Score (/40)", "Recommendation", "Onboarded", "Remarks"])
    for cell in ws2[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="16213E")
    for c in data.get("candidates", []):
        sc = c.get("scores") or {}
        ws2.append([
            c.get("id"), c.get("name"), c.get("discipline"), c.get("designation"),
            c.get("qualification"), c.get("net_set_phd"), c.get("experience_years"),
            c.get("phone"), c.get("email"), c.get("stage"),
            c.get("interview_date") or "—", c.get("panel_members") or "—",
            sc.get("total", 0), c.get("recommendation") or "—",
            "Yes" if c.get("onboarded") else "No", c.get("remarks") or "—"
        ])
    for i, w in enumerate([13, 24, 14, 20, 18, 15, 10, 14, 24, 22, 14, 24, 12, 22, 11, 30], 1):
        ws2.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    # Sheet 3: Discipline Summary
    ws3 = wb.create_sheet("Discipline_Summary")
    ws3.append(["Discipline", "Open Posts", "Total Applicants", "Shortlisted", "Interview Scheduled", "Selected / Offered", "Joined"])
    for cell in ws3[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="16213E")
    for disc in HR_DISCIPLINES:
        open_p = sum(int(v.get("posts") or 0) for v in data.get("vacancies", []) if v.get("discipline") == disc and v.get("status") == "Open")
        cands = [c for c in data.get("candidates", []) if c.get("discipline") == disc]
        ws3.append([
            disc, open_p, len(cands),
            sum(1 for c in cands if c.get("stage") == "Shortlisted"),
            sum(1 for c in cands if c.get("stage") == "Interview / Demo Scheduled"),
            sum(1 for c in cands if c.get("stage") in ("Selected", "Offer Issued")),
            sum(1 for c in cands if c.get("stage") == "Joined"),
        ])
    for i, w in enumerate([16, 13, 16, 13, 20, 18, 12], 1):
        ws3.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return send_file(buf, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", as_attachment=True, download_name="HIT_SH_HR_Recruitment.xlsx")


# ══════════════════════════════════════════════════════════════════════════════
def _get_lan_ips():
    """Return a list of active non-loopback IPv4 addresses for LAN sharing."""
    import socket
    ips = []
    for target in ("10.255.255.255", "192.168.1.1"):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            try:
                s.connect((target, 1))
                primary = s.getsockname()[0]
                if primary and not primary.startswith(("127.", "169.254.")) and primary not in ips:
                    ips.append(primary)
                    break
            finally:
                s.close()
        except Exception:
            pass
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ip = info[4][0]
            if ip and not ip.startswith(("127.", "169.254.")) and ip not in ips:
                ips.append(ip)
    except Exception:
        pass
    return ips


def _ensure_windows_firewall(port=5000):
    """Best-effort check/open for Windows Firewall TCP port when running on Windows.
    Returns True if the firewall allow rule is present, False otherwise."""
    if os.name != "nt":
        return True
    import subprocess, sys
    rule_name = f"HIT Attendance Server (TCP-In {port})"
    try:
        chk = subprocess.run(
            ["netsh", "advfirewall", "firewall", "show", "rule", f"name={rule_name}"],
            capture_output=True, text=True, timeout=5
        )
        if chk.returncode == 0:
            return True
        add_port = subprocess.run(
            [
                "netsh", "advfirewall", "firewall", "add", "rule",
                f"name={rule_name}", "dir=in", "action=allow",
                "protocol=TCP", f"localport={port}", "profile=any"
            ],
            capture_output=True, text=True, timeout=5
        )
        seen_exes = []
        for exe in (sys.executable, getattr(sys, "_base_executable", ""), os.path.realpath(sys.executable)):
            if exe and os.path.exists(exe) and exe not in seen_exes:
                seen_exes.append(exe)
                subprocess.run(
                    [
                        "netsh", "advfirewall", "firewall", "add", "rule",
                        "name=HIT Attendance Python", "dir=in", "action=allow",
                        f"program={exe}", "profile=any"
                    ],
                    capture_output=True, text=True, timeout=5
                )
        return add_port.returncode == 0
    except Exception:
        return False


if __name__ == "__main__":
    debug_mode = os.environ.get("FLASK_DEBUG", "0") == "1"
    port = int(os.environ.get("PORT", 5000))
    fw_ok = _ensure_windows_firewall(port)
    lan_ips = _get_lan_ips()
    print("="*62)
    print("  HIT Attendance & Marks System — Final v5")
    print("  Hindusthan Institute of Technology, Coimbatore")
    print("="*62)
    print(f"  This PC      : http://localhost:{port}")
    if lan_ips:
        for idx, ip in enumerate(lan_ips):
            label = "Other PCs/LAN" if idx == 0 else "Alt LAN IP   "
            print(f"  {label}: http://{ip}:{port}")
    else:
        print(f"  Other PCs/LAN: http://<your-lan-ip>:{port}")
    print(f"  Admin        : admin  /  admin123")
    print(f"  Staff        : staff1 /  staff123")
    if not fw_ok:
        print("  [!] Firewall : Port rule not active — other PCs may be blocked.")
        print("                 Right-click fix_network_access.bat -> Run as admin.")
    if debug_mode:
        print("  Mode         : DEV (auto-reload on file changes, full error tracebacks in browser)")
    print("="*62)
    app.run(host="0.0.0.0", port=port, debug=debug_mode, threaded=True)

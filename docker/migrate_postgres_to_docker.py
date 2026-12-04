"""
One-time migration: copy all data from your existing local Postgres install
(the one NSSM/server.py has been using) into the new Dockerized Postgres.

Run this ONCE, after `docker compose up -d` has created the new empty
database, and BEFORE you point your NSSM service off and switch fully to
Docker. Your old local Postgres install is left completely untouched — this
only reads from it.

Usage:
    1. Temporarily expose the Docker Postgres port so this script (running on
       your Windows host, not inside a container) can reach it. In
       docker-compose.yml, uncomment the two "ports:" lines under the "db"
       service, then run:  docker compose up -d
    2. pip install psycopg2-binary
    3. python migrate_postgres_to_docker.py \\
           --source "postgresql://postgres:OLDPASSWORD@localhost:5432/hit_attendance" \\
           --target "postgresql://hit_admin:NEWPASSWORD@localhost:5432/hit_attendance"
       (NEWPASSWORD is whatever you set in your .env file for POSTGRES_PASSWORD)
    4. Once it says "Done", you can re-comment the "ports:" lines in
       docker-compose.yml and run `docker compose up -d` again to close that
       port back off — it isn't needed for normal operation.
"""
import argparse
import sys

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    print("ERROR: psycopg2 is not installed. Run: pip install psycopg2-binary")
    sys.exit(1)


def normalize(dsn):
    return dsn.replace("postgres://", "postgresql://", 1)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--source", required=True, help="Connection string for your EXISTING local Postgres")
    ap.add_argument("--target", required=True, help="Connection string for the NEW Docker Postgres")
    args = ap.parse_args()

    src = psycopg2.connect(normalize(args.source))
    dst = psycopg2.connect(normalize(args.target))
    dst_cur = dst.cursor()

    dst_cur.execute("""CREATE TABLE IF NOT EXISTS kv_store (
        key TEXT PRIMARY KEY, value JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
    dst_cur.execute("""CREATE TABLE IF NOT EXISTS blob_store (
        key TEXT PRIMARY KEY, content BYTEA NOT NULL, content_type TEXT NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
    dst.commit()

    src_cur = src.cursor()
    print("Copying kv_store (students, attendance, marks, profiles, config, everything JSON)...")
    src_cur.execute("SELECT key, value FROM kv_store")
    count = 0
    for key, value in src_cur.fetchall():
        dst_cur.execute("""INSERT INTO kv_store (key, value) VALUES (%s, %s)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()""",
            (key, psycopg2.extras.Json(value)))
        count += 1
    dst.commit()
    print(f"  {count} record(s) copied.")

    print("Copying blob_store (photos, logos)...")
    src_cur.execute("SELECT key, content, content_type FROM blob_store")
    blob_count = 0
    for key, content, content_type in src_cur.fetchall():
        dst_cur.execute("""INSERT INTO blob_store (key, content, content_type) VALUES (%s, %s, %s)
            ON CONFLICT (key) DO UPDATE SET content = EXCLUDED.content,
                content_type = EXCLUDED.content_type, updated_at = now()""",
            (key, psycopg2.Binary(bytes(content)), content_type))
        blob_count += 1
    dst.commit()
    print(f"  {blob_count} file(s) copied.")

    src_cur.close(); dst_cur.close()
    src.close(); dst.close()
    print(f"\nDone. {count} data record(s) and {blob_count} file(s) migrated into the Docker database.")
    print("Your original local Postgres database is untouched.")


if __name__ == "__main__":
    main()

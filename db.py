"""
Single SQLite database for all persistent data.
Tables: send_history, templates, contact_lists, contact_list_members, scheduled_jobs
"""
import sqlite3
import json
import os
from datetime import datetime

# On Render free tier, use /tmp for the database (resets on restart but keeps
# history/templates during the session). Set DATA_DIR env var for persistence.
DATA_DIR = os.getenv("DATA_DIR", "/tmp" if os.path.exists("/tmp") else ".")
DB_PATH  = os.path.join(DATA_DIR, "pulseupdate.db")


def get_conn():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def init_db():
    with get_conn() as c:
        c.executescript("""
            CREATE TABLE IF NOT EXISTS send_history (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                account_id  TEXT    NOT NULL,
                account_name TEXT   NOT NULL,
                target      TEXT    NOT NULL,
                message     TEXT    NOT NULL,
                status      TEXT    NOT NULL,  -- ok / fail
                error       TEXT,
                sent_at     TEXT    NOT NULL
            );

            CREATE TABLE IF NOT EXISTS templates (
                id      INTEGER PRIMARY KEY AUTOINCREMENT,
                name    TEXT NOT NULL UNIQUE,
                body    TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS contact_lists (
                id      INTEGER PRIMARY KEY AUTOINCREMENT,
                name    TEXT NOT NULL UNIQUE
            );

            CREATE TABLE IF NOT EXISTS contact_list_members (
                id      INTEGER PRIMARY KEY AUTOINCREMENT,
                list_id INTEGER NOT NULL REFERENCES contact_lists(id) ON DELETE CASCADE,
                target  TEXT    NOT NULL
            );

            CREATE TABLE IF NOT EXISTS scheduled_jobs (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                account_id  TEXT NOT NULL,
                targets     TEXT NOT NULL,  -- JSON array
                message     TEXT NOT NULL,
                delay       INTEGER NOT NULL DEFAULT 20,
                run_at      TEXT NOT NULL,  -- ISO datetime
                status      TEXT NOT NULL DEFAULT 'pending',  -- pending/running/done/cancelled
                created_at  TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS daily_counts (
                account_id  TEXT NOT NULL,
                date        TEXT NOT NULL,
                count       INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (account_id, date)
            );
        """)


# ── History ───────────────────────────────────────────────────────────────────

def log_send(account_id, account_name, target, message, status, error=None):
    with get_conn() as c:
        c.execute(
            "INSERT INTO send_history (account_id, account_name, target, message, status, error, sent_at) VALUES (?,?,?,?,?,?,?)",
            (account_id, account_name, target, message, status, error, datetime.now().isoformat(timespec="seconds"))
        )
        if status == "ok":
            today = datetime.now().strftime("%Y-%m-%d")
            c.execute("""
                INSERT INTO daily_counts (account_id, date, count) VALUES (?,?,1)
                ON CONFLICT(account_id, date) DO UPDATE SET count = count + 1
            """, (account_id, today))


def get_history(limit=200):
    with get_conn() as c:
        rows = c.execute(
            "SELECT * FROM send_history ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
    return [dict(r) for r in rows]


def get_failed_last_job(account_id):
    """Return targets that failed in the most recent send job for this account.
    Uses MAX(id) to find the latest failure batch, avoiding timestamp collisions."""
    with get_conn() as c:
        row = c.execute(
            "SELECT MAX(id) as max_id FROM send_history WHERE account_id=? AND status='fail'",
            (account_id,)
        ).fetchone()
        if not row or row["max_id"] is None:
            return []
        # Find the sent_at of the most recent failure, then return all failures at that time
        ref = c.execute(
            "SELECT sent_at FROM send_history WHERE id=?", (row["max_id"],)
        ).fetchone()
        if not ref:
            return []
        rows = c.execute(
            "SELECT DISTINCT target FROM send_history WHERE account_id=? AND status='fail' AND sent_at=?",
            (account_id, ref["sent_at"])
        ).fetchall()
    return [r["target"] for r in rows]


def get_daily_count(account_id):
    today = datetime.now().strftime("%Y-%m-%d")
    with get_conn() as c:
        row = c.execute(
            "SELECT count FROM daily_counts WHERE account_id=? AND date=?",
            (account_id, today)
        ).fetchone()
    return row["count"] if row else 0


# ── Templates ─────────────────────────────────────────────────────────────────

def get_templates():
    with get_conn() as c:
        return [dict(r) for r in c.execute("SELECT * FROM templates ORDER BY name").fetchall()]


def save_template(name, body):
    with get_conn() as c:
        c.execute(
            "INSERT INTO templates (name, body) VALUES (?,?) ON CONFLICT(name) DO UPDATE SET body=excluded.body",
            (name, body)
        )


def delete_template(tid):
    with get_conn() as c:
        c.execute("DELETE FROM templates WHERE id=?", (tid,))


# ── Contact lists ─────────────────────────────────────────────────────────────

def get_lists():
    with get_conn() as c:
        lists = [dict(r) for r in c.execute("SELECT * FROM contact_lists ORDER BY name").fetchall()]
        for lst in lists:
            members = c.execute(
                "SELECT target FROM contact_list_members WHERE list_id=?", (lst["id"],)
            ).fetchall()
            lst["members"] = [m["target"] for m in members]
    return lists


def save_list(name, targets: list[str]):
    with get_conn() as c:
        c.execute("INSERT INTO contact_lists (name) VALUES (?) ON CONFLICT(name) DO NOTHING", (name,))
        row = c.execute("SELECT id FROM contact_lists WHERE name=?", (name,)).fetchone()
        lid = row["id"]
        c.execute("DELETE FROM contact_list_members WHERE list_id=?", (lid,))
        c.executemany("INSERT INTO contact_list_members (list_id, target) VALUES (?,?)",
                      [(lid, t) for t in targets])


def delete_list(lid):
    with get_conn() as c:
        c.execute("DELETE FROM contact_lists WHERE id=?", (lid,))


# ── Scheduled jobs ────────────────────────────────────────────────────────────

def schedule_job(account_id, targets, message, delay, run_at):
    with get_conn() as c:
        c.execute(
            "INSERT INTO scheduled_jobs (account_id, targets, message, delay, run_at, status, created_at) VALUES (?,?,?,?,?,?,?)",
            (account_id, json.dumps(targets), message, delay,
             run_at, "pending", datetime.now().isoformat(timespec="seconds"))
        )


def get_scheduled_jobs():
    with get_conn() as c:
        return [dict(r) for r in
                c.execute("SELECT * FROM scheduled_jobs ORDER BY run_at ASC").fetchall()]


def get_pending_jobs():
    now = datetime.now().isoformat(timespec="seconds")
    with get_conn() as c:
        return [dict(r) for r in
                c.execute("SELECT * FROM scheduled_jobs WHERE status='pending' AND run_at<=?", (now,)).fetchall()]


def set_job_status(jid, status):
    with get_conn() as c:
        c.execute("UPDATE scheduled_jobs SET status=? WHERE id=?", (status, jid))


def cancel_job(jid):
    set_job_status(jid, "cancelled")

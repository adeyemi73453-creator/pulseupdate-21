import asyncio
import json
import os
import random
import threading
import time
from datetime import datetime

from dotenv import load_dotenv
from flask import Flask, jsonify, render_template, request
from telethon import TelegramClient, errors
from telethon.sessions import StringSession

from db import (
    cancel_job, delete_list, delete_template, get_daily_count, get_failed_last_job,
    get_history, get_lists, get_pending_jobs, get_scheduled_jobs, get_templates,
    init_db, log_send, save_list, save_template, schedule_job, set_job_status,
)

load_dotenv()

API_ID   = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH", "")

DAILY_WARN_LIMIT = 150

app = Flask(__name__)

# DB initialised here — Gunicorn doesn't run __main__
init_db()

# ── Single persistent event loop for all Telethon operations ─────────────────
# Flask is sync; Telethon is async. We run one dedicated event loop in a
# background thread and submit coroutines to it with run_coro().
_loop = asyncio.new_event_loop()

def _start_loop(loop):
    asyncio.set_event_loop(loop)
    loop.run_forever()

threading.Thread(target=_start_loop, args=(_loop,), daemon=True).start()

def run_coro(coro):
    """Run a coroutine on the persistent loop and block until it completes."""
    future = asyncio.run_coroutine_threadsafe(coro, _loop)
    return future.result(timeout=120)


def make_client(session_str="") -> TelegramClient:
    """Create a Telethon client with settings optimised for hosted environments."""
    return TelegramClient(
        StringSession(session_str),
        API_ID,
        API_HASH,
        connection_retries=3,
        retry_delay=2,
        timeout=30,
    )

# ── Thread safety ─────────────────────────────────────────────────────────────
_send_lock = threading.Lock()

# ── In-memory login state ─────────────────────────────────────────────────────
pending_login = {"client": None, "phone": None, "phone_code_hash": None}

# ── Send job state ────────────────────────────────────────────────────────────
job = {
    "running":   False,
    "log":       [],
    "done":      False,
    "total":     0,
    "current":   0,
    "stop_flag": False,
}

# ── In-memory accounts store (synced to env var on Render) ───────────────────
# We keep accounts in memory and persist them to a local file when available.
# On Render, the initial value is loaded from the ACCOUNTS_JSON env var.
_accounts_cache: dict | None = None
_ACCOUNTS_FILE = os.path.join(os.getenv("DATA_DIR", "."), "accounts.json")


def load_accounts() -> dict:
    global _accounts_cache
    if _accounts_cache is not None:
        return _accounts_cache

    # Try local file first
    if os.path.exists(_ACCOUNTS_FILE):
        try:
            with open(_ACCOUNTS_FILE, encoding="utf-8") as f:
                _accounts_cache = json.load(f)
                return _accounts_cache
        except Exception:
            pass

    # Fall back to environment variable (Render deployment)
    env_val = os.getenv("ACCOUNTS_JSON", "")
    if env_val:
        try:
            _accounts_cache = json.loads(env_val)
            return _accounts_cache
        except Exception:
            pass

    _accounts_cache = {"active": None, "accounts": []}
    return _accounts_cache


def save_accounts(data: dict):
    global _accounts_cache
    _accounts_cache = data
    # Try to write to local file (works locally and on paid Render with disk)
    try:
        os.makedirs(os.path.dirname(_ACCOUNTS_FILE), exist_ok=True)
        with open(_ACCOUNTS_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
    except Exception:
        pass
    # Print the JSON so it's visible in Render logs — copy it to ACCOUNTS_JSON env var
    print("ACCOUNTS_JSON=" + json.dumps(data, separators=(",", ":")), flush=True)


def get_active_account():
    data      = load_accounts()
    active_id = data.get("active")
    if not active_id:
        return None
    return next((a for a in data["accounts"] if a["id"] == active_id), None)


# ── Core sender ───────────────────────────────────────────────────────────────

async def run_sender(targets: list[str], message: str, session: str,
                     account_id: str, account_name: str, delay: int):
    global job
    job.update(running=True, done=False, log=[], total=len(targets), current=0, stop_flag=False)

    def log(msg):
        job["log"].append(msg)
        print(msg)

    try:
        async with make_client(session) as client:
            me = await client.get_me()
            log(f"Sending as: {me.first_name} (+{me.phone})")
            log(f"Total targets: {len(targets)}  |  Delay: {delay}s\n")

            sent, failed = [], []

            for i, target in enumerate(targets, 1):
                if job["stop_flag"]:
                    log("\n⛔ Stopped by user.")
                    break

                job["current"] = i
                entity = int(target) if target.lstrip("-").isdigit() else target

                try:
                    await client.send_message(entity, message)
                    log(f"[{i}/{len(targets)}] ✅ OK   {target}")
                    sent.append(target)
                    log_send(account_id, account_name, target, message, "ok")
                except errors.FloodWaitError as e:
                    log(f"[{i}/{len(targets)}] ⏳ FLOOD — waiting {e.seconds}s…")
                    await asyncio.sleep(e.seconds + 5)
                    try:
                        await client.send_message(entity, message)
                        log(f"[{i}/{len(targets)}] ✅ OK   {target} (retry)")
                        sent.append(target)
                        log_send(account_id, account_name, target, message, "ok")
                    except Exception as e2:
                        log(f"[{i}/{len(targets)}] ❌ FAIL {target}: {e2}")
                        failed.append(target)
                        log_send(account_id, account_name, target, message, "fail", str(e2))
                except Exception as e:
                    log(f"[{i}/{len(targets)}] ❌ FAIL {target}: {e}")
                    failed.append(target)
                    log_send(account_id, account_name, target, message, "fail", str(e))

                if i < len(targets) and not job["stop_flag"]:
                    actual_delay = delay + random.uniform(-2, 2)
                    await asyncio.sleep(max(1, actual_delay))

            log(f"\nDone: {len(sent)} sent, {len(failed)} failed.")
            if failed:
                log("Failed: " + ", ".join(failed))

            # Daily limit warning
            daily = get_daily_count(account_id)
            if daily >= DAILY_WARN_LIMIT:
                log(f"\n⚠️  Daily count: {daily} messages. Consider slowing down.")

    except Exception as e:
        log(f"❌ Error: {e}")
    finally:
        job["running"]   = False
        job["done"]      = True
        job["stop_flag"] = False


def start_sender_thread(targets, message, session, account_id, account_name, delay):
    def run():
        asyncio.run_coroutine_threadsafe(
            run_sender(targets, message, session, account_id, account_name, delay),
            _loop
        ).result()
    threading.Thread(target=run, daemon=True).start()


# ── Scheduler background thread ───────────────────────────────────────────────

def scheduler_loop():
    while True:
        try:
            pending = get_pending_jobs()
            for j in pending:
                if job["running"]:
                    continue
                acc_data = load_accounts()
                acc = next((a for a in acc_data["accounts"] if a["id"] == j["account_id"]), None)
                if not acc:
                    set_job_status(j["id"], "cancelled")
                    continue
                set_job_status(j["id"], "running")
                targets = json.loads(j["targets"])
                try:
                    start_sender_thread(
                        targets, j["message"], acc["session"],
                        acc["id"], acc["name"], j["delay"]
                    )
                    while job["running"]:
                        time.sleep(2)
                    # Mark done unless user stopped it mid-way
                    final_status = "stopped" if job.get("stop_flag") else "done"
                    set_job_status(j["id"], final_status)
                except Exception as e:
                    print(f"Scheduler job {j['id']} error: {e}")
                    set_job_status(j["id"], "failed")
        except Exception as e:
            print(f"Scheduler error: {e}")
        time.sleep(30)


# ── Main page ─────────────────────────────────────────────────────────────────

@app.route("/")
def index():
    active_acc  = get_active_account()
    templates   = get_templates()
    lists       = get_lists()
    daily_count = get_daily_count(active_acc["id"]) if active_acc else 0
    failed      = get_failed_last_job(active_acc["id"]) if active_acc else []
    return render_template("index.html",
        active_acc=active_acc,
        templates=templates,
        lists=lists,
        daily_count=daily_count,
        daily_limit=DAILY_WARN_LIMIT,
        failed_targets=failed,
    )


@app.route("/send", methods=["POST"])
def send():
    with _send_lock:
        if job["running"]:
            return jsonify({"error": "A send job is already running."}), 400

        acc = get_active_account()
        if not acc:
            return jsonify({"error": "No active account. Go to Accounts and add one first."}), 400

        data        = request.json
        raw_targets = data.get("targets", "")
        message     = data.get("message", "").strip()
        delay       = int(data.get("delay", 20))
        delay       = max(5, min(delay, 300))

        targets = [t.strip() for t in raw_targets.splitlines()
                   if t.strip() and not t.strip().startswith("#")]

        # Duplicate check — preserve insertion order
        seen, dupes, deduped = set(), [], []
        for t in targets:
            if t in seen:
                dupes.append(t)
            else:
                seen.add(t)
                deduped.append(t)
        if dupes:
            return jsonify({"warning": f"Duplicate targets removed: {', '.join(dupes)}",
                            "targets": deduped}), 200

        if not deduped:
            return jsonify({"error": "No targets provided."}), 400
        if not message:
            return jsonify({"error": "Message is empty."}), 400

        daily = get_daily_count(acc["id"])
        if daily >= DAILY_WARN_LIMIT:
            if not data.get("force"):
                return jsonify({
                    "warning": f"This account has already sent {daily} messages today (limit: {DAILY_WARN_LIMIT}). Send anyway?",
                    "daily_limit_hit": True,
                }), 200

        job["log"]  = []
        job["done"] = False
        start_sender_thread(deduped, message, acc["session"], acc["id"], acc["name"], delay)
        return jsonify({"status": "started"})


@app.route("/stop", methods=["POST"])
def stop_job():
    job["stop_flag"] = True
    return jsonify({"status": "stopping"})


@app.route("/status")
def status():
    return jsonify({
        "running": job["running"],
        "done":    job["done"],
        "log":     job["log"],
        "total":   job["total"],
        "current": job["current"],
    })


# ── Templates ─────────────────────────────────────────────────────────────────

@app.route("/templates", methods=["GET"])
def list_templates():
    return jsonify(get_templates())


@app.route("/templates", methods=["POST"])
def create_template():
    data = request.json
    name = data.get("name", "").strip()
    body = data.get("body", "").strip()
    if not name or not body:
        return jsonify({"error": "Name and body required."}), 400
    save_template(name, body)
    return jsonify({"status": "ok"})


@app.route("/templates/<int:tid>", methods=["DELETE"])
def remove_template(tid):
    delete_template(tid)
    return jsonify({"status": "ok"})


# ── Contact lists ─────────────────────────────────────────────────────────────

@app.route("/lists", methods=["GET"])
def list_contact_lists():
    return jsonify(get_lists())


@app.route("/lists", methods=["POST"])
def create_list():
    data    = request.json
    name    = data.get("name", "").strip()
    targets = data.get("targets", [])
    if not name:
        return jsonify({"error": "List name required."}), 400
    if not targets:
        return jsonify({"error": "No targets provided."}), 400
    save_list(name, targets)
    return jsonify({"status": "ok"})


@app.route("/lists/<int:lid>", methods=["DELETE"])
def remove_list(lid):
    delete_list(lid)
    return jsonify({"status": "ok"})


# ── History ───────────────────────────────────────────────────────────────────

@app.route("/history")
def history_page():
    active_acc = get_active_account()
    rows       = get_history(300)
    return render_template("history.html", history=rows, active_acc=active_acc)


# ── Schedule ──────────────────────────────────────────────────────────────────

@app.route("/schedule")
def schedule_page():
    active_acc = get_active_account()
    jobs       = get_scheduled_jobs()
    lists      = get_lists()
    templates  = get_templates()
    return render_template("schedule.html",
        active_acc=active_acc, jobs=jobs, lists=lists, templates=templates)


@app.route("/schedule", methods=["POST"])
def create_schedule():
    acc = get_active_account()
    if not acc:
        return jsonify({"error": "No active account."}), 400

    data        = request.json
    raw_targets = data.get("targets", "")
    message     = data.get("message", "").strip()
    delay       = max(5, min(int(data.get("delay", 20)), 300))
    run_at      = data.get("run_at", "").strip()

    # Validate and normalize run_at to ISO with seconds
    try:
        run_at = datetime.fromisoformat(run_at).isoformat(timespec="seconds")
    except (ValueError, TypeError):
        return jsonify({"error": "Invalid date/time format."}), 400

    targets = [t.strip() for t in raw_targets.splitlines()
               if t.strip() and not t.strip().startswith("#")]

    if not targets:
        return jsonify({"error": "No targets."}), 400
    if not message:
        return jsonify({"error": "Message empty."}), 400

    schedule_job(acc["id"], targets, message, delay, run_at)
    return jsonify({"status": "ok"})


@app.route("/schedule/<int:jid>/cancel", methods=["POST"])
def cancel_schedule(jid):
    cancel_job(jid)
    return jsonify({"status": "ok"})


# ── Import CSV/TXT ────────────────────────────────────────────────────────────

@app.route("/import", methods=["POST"])
def import_targets():
    f = request.files.get("file")
    if not f:
        return jsonify({"error": "No file uploaded."}), 400
    content  = f.read().decode("utf-8", errors="ignore")
    targets  = [l.strip() for l in content.splitlines()
                if l.strip() and not l.strip().startswith("#")]
    return jsonify({"targets": targets, "count": len(targets)})


# ── Account health check ──────────────────────────────────────────────────────

@app.route("/accounts/check/<acc_id>", methods=["POST"])
def check_account(acc_id):
    data = load_accounts()
    acc  = next((a for a in data["accounts"] if a["id"] == acc_id), None)
    if not acc:
        return jsonify({"error": "Account not found."}), 404

    async def do_check():
        client = make_client(acc["session"])
        try:
            await client.connect()
            me = await client.get_me()
            return me
        finally:
            await client.disconnect()

    try:
        me = run_coro(do_check())
        return jsonify({"status": "ok", "name": me.first_name, "phone": me.phone})
    except Exception as e:
        return jsonify({"status": "invalid", "error": str(e)}), 200


# ── Accounts pages ────────────────────────────────────────────────────────────

@app.route("/accounts")
def accounts_page():
    data = load_accounts()
    accs = data["accounts"]
    for a in accs:
        a["daily_count"] = get_daily_count(a["id"])
    return render_template("accounts.html", accounts=accs, active=data.get("active"))


@app.route("/accounts/set-active", methods=["POST"])
def set_active():
    acc_id = request.json.get("id")
    data   = load_accounts()
    if not any(a["id"] == acc_id for a in data["accounts"]):
        return jsonify({"error": "Account not found."}), 404
    data["active"] = acc_id
    save_accounts(data)
    return jsonify({"status": "ok"})


@app.route("/accounts/remove", methods=["POST"])
def remove_account():
    acc_id = request.json.get("id")
    data   = load_accounts()
    data["accounts"] = [a for a in data["accounts"] if a["id"] != acc_id]
    if data.get("active") == acc_id:
        data["active"] = data["accounts"][0]["id"] if data["accounts"] else None
    save_accounts(data)
    return jsonify({"status": "ok"})


# ── Login flow ────────────────────────────────────────────────────────────────
# Login state also tracks async progress so the UI can poll instead of waiting
login_status = {"state": "idle", "error": None}  # states: idle/sending/ready/verifying/done/error


@app.route("/accounts/send-code", methods=["POST"])
def send_code():
    phone = request.json.get("phone", "").strip()
    if not phone:
        return jsonify({"error": "Phone number is required."}), 400

    login_status["state"] = "sending"
    login_status["error"] = None

    async def do_send():
        try:
            client = make_client()
            await client.connect()
            result = await client.send_code_request(phone)
            pending_login["client"]          = client
            pending_login["phone"]           = phone
            pending_login["phone_code_hash"] = result.phone_code_hash
            login_status["state"] = "ready"
        except Exception as e:
            login_status["state"] = "error"
            login_status["error"] = str(e)
            try: await client.disconnect()
            except: pass

    asyncio.run_coroutine_threadsafe(do_send(), _loop)
    return jsonify({"status": "sending"})


@app.route("/accounts/login-status")
def login_status_route():
    return jsonify(login_status)


@app.route("/accounts/verify-code", methods=["POST"])
def verify_code():
    code            = request.json.get("code", "").strip()
    name            = request.json.get("name", "").strip() or "Account"
    client          = pending_login.get("client")
    phone           = pending_login.get("phone")
    phone_code_hash = pending_login.get("phone_code_hash")

    if not client or not phone:
        return jsonify({"error": "No pending login. Request a code first."}), 400

    async def do_verify():
        await client.sign_in(phone=phone, code=code, phone_code_hash=phone_code_hash)
        session_str = client.session.save()
        me          = await client.get_me()
        await client.disconnect()
        return session_str, me

    try:
        session_str, me = run_coro(do_verify())
        display_name    = name or me.first_name
        phone_num       = str(me.phone or phone)
        data            = load_accounts()
        acc_id          = f"acc_{len(data['accounts']) + 1}_{phone_num}"
        data["accounts"].append({"id": acc_id, "name": display_name,
                                  "phone": phone_num, "session": session_str})
        if not data.get("active"):
            data["active"] = acc_id
        save_accounts(data)
        pending_login.update(client=None, phone=None, phone_code_hash=None)
        login_status["state"] = "idle"
        return jsonify({"status": "ok", "name": display_name, "phone": phone_num})
    except errors.SessionPasswordNeededError:
        return jsonify({"error": "2FA_REQUIRED"}), 400
    except Exception as e:
        return jsonify({"error": str(e)}), 400


@app.route("/accounts/verify-2fa", methods=["POST"])
def verify_2fa():
    password = request.json.get("password", "")
    name     = request.json.get("name", "").strip() or "Account"
    client   = pending_login.get("client")
    phone    = pending_login.get("phone")
    if not client:
        return jsonify({"error": "No pending login."}), 400

    async def do_2fa():
        await client.sign_in(password=password)
        session_str = client.session.save()
        me          = await client.get_me()
        await client.disconnect()
        return session_str, me

    try:
        session_str, me = run_coro(do_2fa())
        display_name    = name or me.first_name
        phone_num       = str(me.phone or phone)
        data            = load_accounts()
        acc_id          = f"acc_{len(data['accounts']) + 1}_{phone_num}"
        data["accounts"].append({"id": acc_id, "name": display_name,
                                  "phone": phone_num, "session": session_str})
        if not data.get("active"):
            data["active"] = acc_id
        save_accounts(data)
        pending_login.update(client=None, phone=None, phone_code_hash=None)
        login_status["state"] = "idle"
        return jsonify({"status": "ok", "name": display_name, "phone": phone_num})
    except Exception as e:
        return jsonify({"error": str(e)}), 400


# ── Boot ──────────────────────────────────────────────────────────────────────

@app.template_filter("from_json")
def from_json_filter(value):
    return json.loads(value)


# Start scheduler after all functions are defined (safe for Gunicorn)
threading.Thread(target=scheduler_loop, daemon=True).start()


if __name__ == "__main__":
    app.run(debug=False, port=5000)

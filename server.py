#!/usr/bin/env python3
"""Hermes AgentOS Mission Control Dashboard — Backend Server
Python stdlib only. Read-only connections to Hermes databases.
"""

import json
import hmac
import mimetypes
import os
import queue
import re
import signal
import socket
import sqlite3
import subprocess
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import urlparse, parse_qs

HERMES_HOME = os.environ.get("HERMES_HOME", os.path.expanduser("~/.hermes"))
CONTENT_DIR = os.path.join(HERMES_HOME, "content")
PROJECT_DOC_SKIP_DIRS = {
    ".git", ".github", ".venv", "__pycache__", "node_modules", "dist",
    "build", "target", "graphify-out", "coverage", "backups",
}
DB_LOG = os.path.join(HERMES_HOME, "agent-logs.db")
DB_STATE = os.path.join(HERMES_HOME, "state.db")
DB_KANBAN = os.path.join(HERMES_HOME, "kanban.db")
GATEWAY_JSON = os.path.join(HERMES_HOME, "gateway_state.json")
BOARD_DB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "board.db")
AGENT_UPDATES_DB = os.environ.get(
    "AGENTOS_AGENT_UPDATES_DB",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "agent-updates.db"),
)
AGENTOS_INGEST_TOKEN = os.environ.get("AGENTOS_INGEST_TOKEN", "")
WORKER_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "scripts", "agentos_task_worker.py")
WORKER_LOG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "agentos-task-worker.log")
WORKER_LOCK = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".agentos-task-worker.lock")
WORKER_PID = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".agentos-task-worker.pid")
SYDNEY_AVATAR = os.path.expanduser("~/workspace/avatars/sydney.jpg")
HERMES_CLI = os.environ.get("AGENTOS_HERMES_CLI", os.path.expanduser("~/.local/bin/hermes"))
HERMES_CHAT_PROVIDER = os.environ.get("AGENTOS_HERMES_PROVIDER", "openrouter")
HERMES_CHAT_MODEL = os.environ.get(
    "AGENTOS_HERMES_MODEL",
    "nvidia/nemotron-3-ultra-550b-a55b:free",
)
ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


def normalize_board_status(value):
    status = str(value or "").strip().lower()
    if status == "done":
        return "review"
    if status in {"pending", "in_progress", "review"}:
        return status
    return status or "pending"


def init_board_db():
    conn = sqlite3.connect(BOARD_DB)
    conn.execute("""CREATE TABLE IF NOT EXISTS tasks (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        status TEXT DEFAULT 'pending',
        priority TEXT DEFAULT 'medium',
        notes TEXT DEFAULT '',
        pr_url TEXT DEFAULT '',
        created_at TEXT NOT NULL,
        updated_at TEXT
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS task_deps (
        task_id TEXT NOT NULL,
        depends_on TEXT NOT NULL,
        PRIMARY KEY (task_id, depends_on),
        FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE,
        FOREIGN KEY (depends_on) REFERENCES tasks(id) ON DELETE CASCADE
    )""")
    conn.execute("PRAGMA foreign_keys = ON")
    cols = {r[1] for r in conn.execute("PRAGMA table_info(tasks)").fetchall()}
    if "pr_url" not in cols:
        conn.execute("ALTER TABLE tasks ADD COLUMN pr_url TEXT DEFAULT ''")
    # Clean dependency rows left behind by older code paths that did not enable FK enforcement.
    conn.execute("""DELETE FROM task_deps
        WHERE task_id NOT IN (SELECT id FROM tasks)
           OR depends_on NOT IN (SELECT id FROM tasks)""")
    # Do not auto-seed demo/operator tasks here. Production boards should stay
    # empty when cleared; task creation belongs to the operator/orchestrator.
    # The board workflow uses review as the post-worker review gate.
    # Normalize any done rows back into review so automation cannot skip human review.
    conn.execute("UPDATE tasks SET status = 'review', updated_at = COALESCE(updated_at, created_at) WHERE status = 'done'")
    conn.commit()
    conn.close()


def init_agent_updates_db():
    """Create the local event store used by remote Hermes/Claude agents."""
    conn = sqlite3.connect(AGENT_UPDATES_DB)
    conn.execute("""CREATE TABLE IF NOT EXISTS agent_updates (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id TEXT NOT NULL UNIQUE,
        agent_id TEXT NOT NULL,
        agent_name TEXT NOT NULL,
        agent_type TEXT NOT NULL,
        event_type TEXT NOT NULL,
        status TEXT NOT NULL,
        task TEXT NOT NULL,
        model TEXT NOT NULL,
        session_id TEXT NOT NULL,
        input_tokens INTEGER NOT NULL DEFAULT 0,
        output_tokens INTEGER NOT NULL DEFAULT 0,
        cache_read_tokens INTEGER NOT NULL DEFAULT 0,
        cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
        cost_usd REAL NOT NULL DEFAULT 0,
        turns INTEGER NOT NULL DEFAULT 0,
        duration_ms INTEGER NOT NULL DEFAULT 0,
        occurred_at TEXT NOT NULL,
        received_at TEXT NOT NULL,
        metadata_json TEXT NOT NULL DEFAULT '{}'
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_agent_updates_agent_time ON agent_updates(agent_id, received_at DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_agent_updates_time ON agent_updates(received_at DESC)")
    conn.commit()
    conn.close()


def _bounded_text(value, name, limit, required=False):
    text = str(value or "").strip()
    if required and not text:
        raise ValueError(f"Missing {name}")
    if len(text) > limit:
        raise ValueError(f"{name} exceeds {limit} characters")
    return text


def _nonnegative_number(value, name, integer=True):
    try:
        number = int(value or 0) if integer else float(value or 0)
    except (TypeError, ValueError):
        raise ValueError(f"{name} must be a number")
    if number < 0:
        raise ValueError(f"{name} must be non-negative")
    return number


def record_agent_update(payload):
    """Validate and idempotently store one update from an external agent."""
    if not isinstance(payload, dict):
        raise ValueError("JSON body must be an object")
    usage = payload.get("usage") or {}
    metadata = payload.get("metadata") or {}
    if not isinstance(usage, dict):
        raise ValueError("usage must be an object")
    if not isinstance(metadata, dict):
        raise ValueError("metadata must be an object")
    metadata_json = json.dumps(metadata, separators=(",", ":"), sort_keys=True)
    if len(metadata_json.encode("utf-8")) > 8192:
        raise ValueError("metadata exceeds 8192 bytes")

    now = datetime.now(timezone.utc).isoformat()
    event_id = _bounded_text(payload.get("event_id") or str(uuid.uuid4()), "event_id", 200, True)
    values = {
        "event_id": event_id,
        "agent_id": _bounded_text(payload.get("agent_id"), "agent_id", 160, True),
        "agent_name": _bounded_text(payload.get("agent_name") or payload.get("agent_id"), "agent_name", 200, True),
        "agent_type": _bounded_text(payload.get("agent_type") or "other", "agent_type", 40, True),
        "event_type": _bounded_text(payload.get("event_type") or "status", "event_type", 40, True),
        "status": _bounded_text(payload.get("status") or "unknown", "status", 40, True),
        "task": _bounded_text(payload.get("task"), "task", 2000),
        "model": _bounded_text(payload.get("model"), "model", 200),
        "session_id": _bounded_text(payload.get("session_id"), "session_id", 200),
        "input_tokens": _nonnegative_number(usage.get("input_tokens"), "usage.input_tokens"),
        "output_tokens": _nonnegative_number(usage.get("output_tokens"), "usage.output_tokens"),
        "cache_read_tokens": _nonnegative_number(usage.get("cache_read_tokens"), "usage.cache_read_tokens"),
        "cache_creation_tokens": _nonnegative_number(usage.get("cache_creation_tokens"), "usage.cache_creation_tokens"),
        "cost_usd": _nonnegative_number(usage.get("cost_usd"), "usage.cost_usd", integer=False),
        "turns": _nonnegative_number(usage.get("turns"), "usage.turns"),
        "duration_ms": _nonnegative_number(usage.get("duration_ms"), "usage.duration_ms"),
        "occurred_at": _bounded_text(payload.get("occurred_at") or now, "occurred_at", 64, True),
        "received_at": now,
        "metadata_json": metadata_json,
    }
    columns = list(values)
    conn = sqlite3.connect(AGENT_UPDATES_DB)
    try:
        cursor = conn.execute(
            f"INSERT OR IGNORE INTO agent_updates ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
            [values[column] for column in columns],
        )
        conn.commit()
        created = cursor.rowcount == 1
        row = conn.execute("SELECT id FROM agent_updates WHERE event_id = ?", (event_id,)).fetchone()
        return {"created": created, "event_id": event_id, "id": row[0] if row else None}
    finally:
        conn.close()


def external_agents_data(limit=100, days=None, local_tokens=None):
    """Return latest agent state, recent events, and submitted usage.

    Usage sums skip heartbeat events: Hermes heartbeats carry the turn's running
    total, which the turn's final event repeats, so summing them double-counts.
    Each agent also gets its most recent non-empty model and its token total for
    the selected time frame, because its latest event is often a token-less
    "working" status.
    """
    empty_usage = {
        "events": 0, "input_tokens": 0, "output_tokens": 0,
        "cache_read_tokens": 0, "cache_creation_tokens": 0,
        "cost_usd": 0.0, "turns": 0, "duration_ms": 0,
    }
    local_agent = "hermes:" + socket.gethostname().split(".", 1)[0].lower()

    def add_local_usage(agents, usage, overlap=(0, 0)):
        if local_tokens is None:
            return
        added_input = local_tokens["input"] - overlap[0]
        added_output = local_tokens["output"] - overlap[1]
        usage["input_tokens"] += added_input
        usage["output_tokens"] += added_output
        agent = next((a for a in agents if a["agent_id"] == local_agent), None)
        if agent is None:
            agent = {"agent_id": local_agent, "agent_type": "hermes", "agent_name": f"Hermes on {local_agent.split(':', 1)[1]}",
                     "status": "recorded", "display_model": "", "range_tokens": 0}
            agents.append(agent)
        agent["range_tokens"] += added_input + added_output

    conn = safe_read_db(AGENT_UPDATES_DB)
    if not conn:
        agents = []
        add_local_usage(agents, empty_usage)
        return {"agents": agents, "recent": [], "usage": empty_usage}
    try:
        limit = max(1, min(int(limit), 500))
        rows = [dict(row) for row in conn.execute(
            "SELECT * FROM agent_updates ORDER BY received_at DESC, id DESC LIMIT ?", (limit,)
        ).fetchall()]
        agent_rows = [dict(row) for row in conn.execute("""
            SELECT * FROM (
                SELECT agent_updates.*,
                    ROW_NUMBER() OVER (
                        PARTITION BY agent_id
                        ORDER BY received_at DESC, id DESC
                    ) AS agent_rank
                FROM agent_updates
            )
            WHERE agent_rank = 1
            ORDER BY received_at DESC, id DESC
        """).fetchall()]
        for row in rows:
            try:
                row["metadata"] = json.loads(row.pop("metadata_json") or "{}")
            except Exception:
                row["metadata"] = {}
        latest = []
        now = datetime.now(timezone.utc)
        for row in agent_rows:
            row.pop("agent_rank", None)
            try:
                row["metadata"] = json.loads(row.pop("metadata_json") or "{}")
            except Exception:
                row["metadata"] = {}
            received = _parse_iso_ts(row.get("received_at"))
            age = int((now - received).total_seconds()) if received else None
            row["age_seconds"] = max(0, age) if age is not None else None
            row["active"] = bool(age is not None and age <= 600 and row.get("status") in {"active", "running", "working"})
            latest.append(row)

        usage_where = "WHERE event_type != 'heartbeat'"
        usage_params = []
        if days:
            usage_where += " AND received_at >= ?"
            usage_params.append(datetime.fromtimestamp(time.time() - days * 86400, timezone.utc).isoformat())
        per_agent = {r[0]: (int(r[1] or 0), float(r[2] or 0)) for r in conn.execute(
            f"SELECT agent_id, SUM(input_tokens + output_tokens), SUM(cost_usd) FROM agent_updates {usage_where} GROUP BY agent_id",
            usage_params,
        ).fetchall()}
        last_models = {r[0]: r[1] for r in conn.execute("""
            SELECT agent_id, model FROM (
                SELECT agent_id, model, ROW_NUMBER() OVER (
                    PARTITION BY agent_id ORDER BY received_at DESC, id DESC) AS rn
                FROM agent_updates WHERE model != ''
            ) WHERE rn = 1
        """).fetchall()}
        for row in latest:
            tokens, cost = per_agent.get(row["agent_id"], (0, 0.0))
            row["range_tokens"] = tokens
            row["range_cost_usd"] = round(cost, 6)
            row["display_model"] = row.get("model") or last_models.get(row["agent_id"], "")

        totals = conn.execute(f"""SELECT COUNT(*) AS events,
            COALESCE(SUM(input_tokens), 0) AS input_tokens,
            COALESCE(SUM(output_tokens), 0) AS output_tokens,
            COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens,
            COALESCE(SUM(cache_creation_tokens), 0) AS cache_creation_tokens,
            COALESCE(SUM(cost_usd), 0) AS cost_usd,
            COALESCE(SUM(turns), 0) AS turns,
            COALESCE(SUM(duration_ms), 0) AS duration_ms
            FROM agent_updates {usage_where}""", usage_params).fetchone()
        usage = dict(totals)
        usage["cost_usd"] = round(float(usage["cost_usd"] or 0), 6)
        if local_tokens is not None:
            # A local Hermes session is counted from state.db. Keep reported
            # events for sessions no longer in that database.
            try:
                conn.execute("ATTACH DATABASE ? AS hermes", (f"{Path(DB_STATE).resolve().as_uri()}?mode=ro",))
                overlap = conn.execute(f"""
                    SELECT COALESCE(SUM(input_tokens), 0), COALESCE(SUM(output_tokens), 0)
                    FROM agent_updates {usage_where} AND agent_id = ?
                      AND session_id IN (SELECT id FROM hermes.sessions)
                    """, [*usage_params, local_agent]).fetchone()
                add_local_usage(latest, usage, overlap)
            except sqlite3.Error:
                # Keep report totals if the local source disappears during the read.
                pass
        return {"agents": latest, "recent": rows[:50], "usage": usage}
    finally:
        conn.close()


def safe_read_db(db_path):
    """Read-only SQLite connection with mode=ro."""
    if not os.path.exists(db_path):
        return None
    try:
        uri = f"file:{db_path}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=5)
        conn.execute("PRAGMA query_only=1")
        conn.row_factory = sqlite3.Row
        return conn
    except Exception:
        return None


def _pid_is_running(pid):
    try:
        os.kill(int(pid), 0)
        return True
    except Exception:
        return False


def _worker_processes():
    try:
        out = subprocess.run(
            ["ps", "-eo", "pid=,args="],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=5,
            check=False,
        ).stdout or ""
    except Exception:
        return []
    procs = []
    for line in out.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 1)
        if len(parts) != 2:
            continue
        pid_text, args = parts
        if WORKER_SCRIPT not in args:
            continue
        try:
            pid = int(pid_text)
        except ValueError:
            continue
        procs.append({"pid": pid, "args": args})
    return procs


def _parse_iso_ts(value):
    if not value:
        return None
    try:
        text = str(value).replace("Z", "+00:00")
        return datetime.fromisoformat(text)
    except Exception:
        return None


def _worker_claim_time(notes):
    matches = re.findall(r"AGENTOS_WORKER_CLAIM=([^\s]+)", notes or "")
    if not matches:
        return None
    return _parse_iso_ts(matches[-1])


def _current_worker_task():
    conn = safe_read_db(BOARD_DB)
    if not conn:
        return None
    try:
        rows = conn.execute(
            """SELECT id, title, status, priority, notes, updated_at, created_at
               FROM tasks
               WHERE status = 'in_progress'
               ORDER BY COALESCE(updated_at, created_at) DESC"""
        ).fetchall()
        now = datetime.now(timezone.utc)
        for row in rows:
            task = dict(row)
            claim_dt = _worker_claim_time(task.get("notes", ""))
            updated_dt = _parse_iso_ts(task.get("updated_at") or task.get("created_at"))
            age_dt = claim_dt or updated_dt
            stale_seconds = None
            if age_dt:
                stale_seconds = max(0, int((now - age_dt).total_seconds()))
            task["claimed_at"] = claim_dt.isoformat() if claim_dt else None
            task["stale_seconds"] = stale_seconds
            task["stale"] = bool(stale_seconds is not None and stale_seconds > 2 * 60 * 60)
            task["notes"] = (task.get("notes") or "")[-1200:]
            return task
        return None
    except Exception:
        return None
    finally:
        conn.close()


def _tail_file(path, max_lines=120, max_bytes=65536):
    try:
        if not os.path.isfile(path):
            return []
        size = os.path.getsize(path)
        with open(path, "rb") as f:
            if size > max_bytes:
                f.seek(-max_bytes, os.SEEK_END)
            data = f.read().decode("utf-8", errors="replace")
        return data.splitlines()[-max_lines:]
    except Exception as exc:
        return [f"[error reading log: {exc}]"]


def worker_log_tail(lines=120):
    try:
        lines = max(10, min(int(lines), 500))
    except Exception:
        lines = 120
    return {
        "path": WORKER_LOG,
        "exists": os.path.isfile(WORKER_LOG),
        "lines": _tail_file(WORKER_LOG, lines),
    }


def _validated_hermes_prompt(prompt, timeout):
    prompt = str(prompt or "").strip()
    if not prompt:
        raise ValueError("Prompt is empty")
    if len(prompt) > 12000:
        raise ValueError("Prompt too long; keep dashboard chat under 12k chars")
    try:
        timeout = max(30, min(int(timeout or 240), 600))
    except Exception:
        timeout = 240
    return prompt, timeout


def hermes_chat_command(prompt):
    return [
        HERMES_CLI,
        "chat",
        "--provider",
        HERMES_CHAT_PROVIDER,
        "-m",
        HERMES_CHAT_MODEL,
        "--source",
        "agentos-dashboard",
        "-q",
        prompt,
    ]


def _clean_hermes_line(line):
    line = ANSI_ESCAPE_RE.sub("", str(line or "")).strip()
    if "┊" in line:
        line = line.split("┊", 1)[1].strip()
    return re.sub(r"\s+", " ", line)


def _progress_message(line):
    cleaned = _clean_hermes_line(line)
    if not cleaned:
        return ""
    if "┊" in line or cleaned.startswith(("⚠", "❌", "⏳")):
        return cleaned
    return ""


def _extract_hermes_result(lines):
    clean_lines = [ANSI_ESCAPE_RE.sub("", line.rstrip("\r\n")) for line in lines]
    starts = [i for i, line in enumerate(clean_lines) if line.lstrip().startswith("╭─") and "Hermes" in line]
    response = ""
    if starts:
        start = starts[-1] + 1
        end = next((i for i in range(start, len(clean_lines)) if clean_lines[i].lstrip().startswith("╰")), len(clean_lines))
        response_lines = []
        for line in clean_lines[start:end]:
            if line.startswith("│"):
                line = line[1:]
                if line.startswith(" "):
                    line = line[1:]
            elif line.startswith("    "):
                line = line[4:]
            response_lines.append(line.rstrip())
        while response_lines and not response_lines[0]:
            response_lines.pop(0)
        while response_lines and not response_lines[-1]:
            response_lines.pop()
        response = "\n".join(response_lines)
    session_id = ""
    for line in clean_lines:
        match = re.match(r"\s*Session:\s+(\S+)", line)
        if match:
            session_id = match.group(1)
    return response, session_id


def _stop_process(proc):
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def iter_hermes_chat(prompt, timeout=240, popen_factory=subprocess.Popen):
    try:
        prompt, timeout = _validated_hermes_prompt(prompt, timeout)
    except ValueError as exc:
        yield {"type": "done", "ok": False, "error": str(exc), "exit_code": 2}
        return

    started = time.time()
    env = os.environ.copy()
    env["HERMES_HOME"] = HERMES_HOME
    env["PYTHONUNBUFFERED"] = "1"
    command = hermes_chat_command(prompt)
    yield {
        "type": "start",
        "provider": HERMES_CHAT_PROVIDER,
        "model": HERMES_CHAT_MODEL,
    }
    try:
        proc = popen_factory(
            command,
            cwd=os.path.expanduser("~"),
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            bufsize=1,
        )
    except FileNotFoundError:
        yield {
            "type": "done",
            "ok": False,
            "error": f"hermes CLI not found at {HERMES_CLI}",
            "exit_code": 127,
        }
        return
    except Exception as exc:
        yield {"type": "done", "ok": False, "error": str(exc), "exit_code": 1}
        return

    line_queue = queue.Queue()

    def read_stdout():
        try:
            for line in proc.stdout or ():
                line_queue.put(line)
        finally:
            line_queue.put(None)

    reader = threading.Thread(target=read_stdout, name="agentos-hermes-chat", daemon=True)
    reader.start()
    lines = []
    timed_out = False
    try:
        while True:
            remaining = timeout - (time.time() - started)
            if remaining <= 0:
                timed_out = True
                _stop_process(proc)
                break
            try:
                line = line_queue.get(timeout=min(0.25, remaining))
            except queue.Empty:
                continue
            if line is None:
                break
            lines.append(line)
            progress = _progress_message(line)
            if progress:
                yield {
                    "type": "progress",
                    "message": progress,
                    "elapsed_seconds": round(time.time() - started, 1),
                }
        returncode = proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            _stop_process(proc)

    elapsed = round(time.time() - started, 1)
    if timed_out:
        yield {
            "type": "done",
            "ok": False,
            "error": f"Hermes timed out after {timeout}s",
            "exit_code": 124,
            "elapsed_seconds": elapsed,
        }
        return

    response, session_id = _extract_hermes_result(lines)
    if returncode != 0 or not response:
        diagnostic = "\n".join(_clean_hermes_line(line) for line in lines if _clean_hermes_line(line))[-4000:]
        yield {
            "type": "done",
            "ok": False,
            "error": diagnostic or f"Hermes exited with status {returncode}",
            "exit_code": returncode,
            "elapsed_seconds": elapsed,
            "session_id": session_id,
        }
        return
    yield {
        "type": "done",
        "ok": True,
        "response": response,
        "exit_code": returncode,
        "elapsed_seconds": elapsed,
        "session_id": session_id,
    }


def run_hermes_chat(prompt, timeout=240):
    final = None
    for event in iter_hermes_chat(prompt, timeout):
        if event.get("type") == "done":
            final = event
    return final or {"ok": False, "error": "Hermes ended without a final event"}


def encode_ndjson_event(event):
    return (json.dumps(event, ensure_ascii=False, default=str) + "\n").encode("utf-8")


def reset_stale_task(task_id):
    if not task_id:
        return {"ok": False, "error": "Missing task id"}
    conn = sqlite3.connect(BOARD_DB)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute("SELECT id, title, status, notes FROM tasks WHERE id=?", (task_id,)).fetchone()
        if not row:
            return {"ok": False, "error": "Task not found"}
        if row["status"] != "in_progress":
            return {"ok": False, "error": "Only in_progress tasks can be reset"}
        notes = (row["notes"] or "").rstrip()
        stamp = datetime.now(timezone.utc).isoformat()
        notes = f"{notes}\n\nAGENTOS_OPERATOR_RESET={stamp}\nReset stale task to pending from worker health panel.".strip()
        conn.execute("UPDATE tasks SET status='pending', notes=?, updated_at=? WHERE id=?", (notes, stamp, task_id))
        conn.commit()
        return {"ok": True, "task_id": task_id}
    finally:
        conn.close()


def worker_status():
    pid = None
    pid_source = None
    running = False
    stale_pid_file = False
    if os.path.isfile(WORKER_PID):
        try:
            pid = int(Path(WORKER_PID).read_text(encoding="utf-8").strip())
            pid_source = "pidfile"
            running = _pid_is_running(pid)
            stale_pid_file = not running
        except Exception:
            pid = None
    processes = _worker_processes()
    if processes:
        running = True
        pid = processes[0]["pid"]
        pid_source = pid_source or "ps"
    elif stale_pid_file:
        try:
            os.remove(WORKER_PID)
        except Exception:
            pass
    last_log_at = None
    log_size = 0
    if os.path.isfile(WORKER_LOG):
        try:
            last_log_at = os.path.getmtime(WORKER_LOG)
            log_size = os.path.getsize(WORKER_LOG)
        except Exception:
            last_log_at = None
    return {
        "running": running,
        "pid": pid,
        "pid_source": pid_source,
        "process_count": len(processes),
        "lock_exists": os.path.exists(WORKER_LOCK),
        "pid_file_exists": os.path.exists(WORKER_PID),
        "log_path": WORKER_LOG,
        "log_size": log_size,
        "last_log_at": last_log_at,
        "script": WORKER_SCRIPT,
        "current_task": _current_worker_task(),
    }


def start_worker():
    status = worker_status()
    if status["running"]:
        return {"ok": True, "already_running": True, "status": status}
    os.makedirs(os.path.dirname(WORKER_LOG), exist_ok=True)
    with open(WORKER_LOG, "ab") as logf:
        proc = subprocess.Popen(
            ["python3", WORKER_SCRIPT],
            cwd=os.path.dirname(os.path.abspath(__file__)),
            stdout=logf,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    time.sleep(0.4)
    status = worker_status()
    return {"ok": status["running"], "pid": proc.pid, "status": status}


def stop_worker():
    status = worker_status()
    pids = []
    if status.get("pid"):
        pids.append(int(status["pid"]))
    for proc in _worker_processes():
        if proc["pid"] not in pids:
            pids.append(proc["pid"])
    if not pids:
        return {"ok": True, "already_stopped": True, "status": worker_status()}
    for pid in pids:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.time() + 3
    while time.time() < deadline:
        if not any(_pid_is_running(pid) for pid in pids):
            break
        time.sleep(0.2)
    survivors = [pid for pid in pids if _pid_is_running(pid)]
    for pid in survivors:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    try:
        if os.path.isfile(WORKER_PID):
            os.remove(WORKER_PID)
    except Exception:
        pass
    return {"ok": True, "stopped_pids": pids, "status": worker_status()}


def gateway_data():
    if not os.path.exists(GATEWAY_JSON):
        return {"state": "unknown", "platforms": [], "active_agents": 0, "uptime": "N/A"}
    try:
        with open(GATEWAY_JSON) as f:
            data = json.load(f)
        pid = data.get("pid")
        uptime = "N/A"
        if pid:
            try:
                elapsed = _process_elapsed_seconds(int(pid))
                if elapsed is not None:
                    uptime = _format_duration(elapsed)
            except Exception:
                pass
        return {
            "state": data.get("gateway_state", "unknown"),
            "platforms": data.get("platforms", []),
            "active_agents": data.get("active_agents", 0) if isinstance(data.get("active_agents"), int) else len(data.get("active_agents", [])),
            "uptime": uptime,
        }
    except Exception:
        return {"state": "error", "platforms": [], "active_agents": 0, "uptime": "N/A"}


def _process_elapsed_seconds(pid: int):
    """Return elapsed seconds since the given PID started, or None."""
    try:
        stat_path = Path(f"/proc/{pid}/stat")
        if not stat_path.exists():
            return None
        start_ticks = int(stat_path.read_text(encoding="utf-8").split()[21])
        clk_tck = os.sysconf("SC_CLK_TCK")
        uptime_seconds = _uptime_seconds()
        if uptime_seconds is None:
            return None
        process_start_seconds = start_ticks / clk_tck
        elapsed = max(0, uptime_seconds - process_start_seconds)
        return elapsed
    except Exception:
        return None


def _uptime_seconds():
    try:
        with open("/proc/uptime") as f:
            return float(f.read().split()[0])
    except Exception:
        return None


def _format_duration(seconds: float) -> str:
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        h = seconds // 3600
        m = (seconds % 3600) // 60
        return f"{h}h {m}m"
    d = seconds // 86400
    h = (seconds % 86400) // 3600
    return f"{d}d {h}h"


def activity_data():
    conn = safe_read_db(DB_LOG)
    if not conn:
        return {"entries": [], "agents": {}, "totals": {"total": 0, "completed": 0, "failed": 0}, "by_day": []}
    try:
        rows = conn.execute("SELECT * FROM agent_logs ORDER BY created_at DESC, id DESC LIMIT 50").fetchall()
        entries = [dict(r) for r in rows]

        agent_stats = {}
        for r in entries:
            name = r["agent_name"]
            if name not in agent_stats:
                agent_stats[name] = {"total": 0, "completed": 0, "failed": 0, "last_task": "", "last_seen": "", "model": ""}
            agent_stats[name]["total"] += 1
            if r["status"] == "completed":
                agent_stats[name]["completed"] += 1
            elif r["status"] == "failed":
                agent_stats[name]["failed"] += 1
            if not agent_stats[name]["last_task"]:
                agent_stats[name]["last_task"] = r["task_description"]
                agent_stats[name]["last_seen"] = r["created_at"]
                agent_stats[name]["model"] = r.get("model_used", "")

        totals = {"total": len(entries), "completed": sum(1 for e in entries if e["status"] == "completed"), "failed": sum(1 for e in entries if e["status"] == "failed")}

        # 7-day breakdown
        day_counts = {}
        for e in entries:
            try:
                day = e["created_at"][:10]
                day_counts[day] = day_counts.get(day, 0) + 1
            except Exception:
                pass
        by_day = [{"date": d, "total": c} for d, c in sorted(day_counts.items())[-7:]]

        conn.close()
        return {"entries": entries, "agents": agent_stats, "totals": totals, "by_day": by_day}
    except Exception:
        conn.close()
        return {"entries": [], "agents": {}, "totals": {"total": 0, "completed": 0, "failed": 0}, "by_day": []}


def sessions_data(days=None):
    conn = safe_read_db(DB_STATE)
    if not conn:
        return {"count": 0, "messages": 0, "tokens": {"input": 0, "output": 0, "cache": 0}, "recent": [], "model_breakdown": {}}
    try:
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]

        count = 0
        messages = 0
        tokens = {"input": 0, "output": 0, "cache": 0}
        recent = []
        session_usage_available = False

        if "sessions" in tables:
            where = ""
            params = []
            if days:
                cutoff = time.time() - (days * 86400)
                where = "WHERE started_at >= ?"
                params = [cutoff]
            count = conn.execute(f"SELECT COUNT(*) FROM sessions {where}", params).fetchone()[0]
            cols = {r[1] for r in conn.execute("PRAGMA table_info(sessions)").fetchall()}
            has_input = "input_tokens" in cols
            has_output = "output_tokens" in cols
            if has_input or has_output:
                session_usage_available = True
                row = conn.execute(
                    f"SELECT SUM({('input_tokens' if has_input else '0')}), SUM({('output_tokens' if has_output else '0')}) FROM sessions {where}",
                    params
                ).fetchone()
                tokens = {
                    "input": row[0] or 0 if has_input else 0,
                    "output": row[1] or 0 if has_output else 0,
                    "cache": 0,
                }
            wanted = [
                "id", "source", "model", "started_at", "ended_at", "end_reason",
                "message_count", "tool_call_count", "input_tokens", "output_tokens",
                "cache_read_tokens", "reasoning_tokens", "title", "api_call_count",
            ]
            safe_cols = [c for c in wanted if c in cols]
            if safe_cols:
                col_sql = ", ".join(safe_cols)
                recent = [dict(r) for r in conn.execute(f"SELECT {col_sql} FROM sessions ORDER BY rowid DESC LIMIT 25").fetchall()]
                recent = _annotate_recent_sessions(recent, _board_tasks())
            else:
                recent = []

            model_breakdown = {}
            model_tokens = {}
            if "model" in cols:
                for row in conn.execute("SELECT model, COUNT(*), SUM(input_tokens), SUM(output_tokens) FROM sessions GROUP BY model ORDER BY COUNT(*) DESC").fetchall():
                    model_breakdown[row[0] or "unknown"] = row[1]
                    model_tokens[row[0] or "unknown"] = {
                        "input": row[2] or 0,
                        "output": row[3] or 0,
                    }

        if "messages" in tables:
            messages = conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]

        if "token_usage" in tables and not session_usage_available and not days:
            row = conn.execute("SELECT SUM(input_tokens), SUM(output_tokens), SUM(cache_tokens) FROM token_usage").fetchone()
            if row:
                tokens = {"input": row[0] or 0, "output": row[1] or 0, "cache": row[2] or 0}

        conn.close()
        return {"count": count, "messages": messages, "tokens": tokens, "recent": recent, "model_breakdown": model_breakdown, "model_tokens": model_tokens,
                "session_usage_available": session_usage_available}
    except Exception:
        conn.close()
        return {"count": 0, "messages": 0, "tokens": {"input": 0, "output": 0, "cache": 0}, "recent": [], "model_breakdown": {}}


def vps_health():
    result = {"cpu": 0, "ram_used": 0, "ram_total": 0, "ram_pct": 0, "disk_used": 0, "disk_total": 0, "disk_pct": 0}
    try:
        # CPU
        def read_stat():
            with open("/proc/stat") as f:
                parts = f.readline().split()
            return sum(int(p) for p in parts[1:5]), int(parts[4])

        t1, idle1 = read_stat()
        time.sleep(0.1)
        t2, idle2 = read_stat()
        total = t2 - t1
        idle = idle2 - idle1
        result["cpu"] = round((1 - idle / max(total, 1)) * 100, 1)

        # RAM
        with open("/proc/meminfo") as f:
            mem = {}
            for line in f:
                parts = line.split()
                if parts[0] in ("MemTotal:", "MemAvailable:"):
                    mem[parts[0]] = int(parts[1]) * 1024
        total_ram = mem.get("MemTotal:", 1)
        avail_ram = mem.get("MemAvailable:", total_ram)
        result["ram_total"] = total_ram
        result["ram_used"] = total_ram - avail_ram
        result["ram_pct"] = round((1 - avail_ram / total_ram) * 100, 1)

        # Disk
        st = os.statvfs("/")
        result["disk_total"] = st.f_blocks * st.f_frsize
        result["disk_used"] = (st.f_blocks - st.f_bfree) * st.f_frsize
        result["disk_pct"] = round(result["disk_used"] / max(result["disk_total"], 1) * 100, 1)
    except Exception:
        pass
    return result


def hermes_cron_jobs():
    jobs = []
    jobs_file = os.path.join(HERMES_HOME, "cron", "jobs.json")
    if not os.path.isfile(jobs_file):
        return jobs
    try:
        with open(jobs_file) as f:
            data = json.load(f)
    except Exception:
        return jobs

    for job in data.get("jobs", []):
        name = job.get("name") or job.get("id") or "Hermes job"
        schedule = job.get("schedule_display") or ""
        if not schedule:
            raw_schedule = job.get("schedule") or {}
            if isinstance(raw_schedule, dict):
                schedule = raw_schedule.get("display") or raw_schedule.get("expr") or raw_schedule.get("run_at") or ""
            else:
                schedule = str(raw_schedule)
        mode = "script-only" if job.get("no_agent") else "agent"
        script = job.get("script")
        command = name
        if script:
            command = f"{name} — {script}"
        status = "active" if job.get("enabled", True) else "paused"
        if job.get("state") and job.get("state") != "scheduled":
            status = str(job.get("state"))
        next_run = job.get("next_run_at") or "not scheduled"
        repeat = job.get("repeat") or {}
        repeat_text = "forever" if repeat.get("times") is None else f"{repeat.get('completed', 0)}/{repeat.get('times')}"
        description = f"{status}; next {next_run}; {mode}; repeat {repeat_text}"
        if job.get("last_status"):
            description += f"; last {job.get('last_status')}"

        jobs.append({
            "schedule": schedule,
            "command": command,
            "owner": "hermes",
            "description": description,
            "source": f"{jobs_file}#{job.get('id', '')}",
            "job_id": job.get("id"),
            "enabled": job.get("enabled", True),
            "state": job.get("state"),
            "next_run_at": next_run,
        })
    return jobs


def cron_jobs():
    jobs = hermes_cron_jobs()
    crontab_files = [
        "/var/spool/cron/crontabs/root",
        "/etc/crontab",
    ]
    cron_d = "/etc/cron.d"

    def parse_line(line, source, is_system=False):
        line = line.strip()
        if not line or line.startswith("#"):
            return None
        parts = line.split()
        if len(parts) < 6:
            return None
        if is_system:
            schedule = " ".join(parts[:5])
            owner = parts[5] if len(parts) > 5 else "unknown"
            command = " ".join(parts[6:])
        else:
            schedule = " ".join(parts[:5])
            owner = "hermes"
            command = " ".join(parts[5:])

        # Plain English schedule
        desc = schedule
        try:
            fields = schedule.split()
            if len(fields) == 5:
                min_f, hr_f, dom_f, mon_f, dow_f = fields
                if hr_f.isdigit() and min_f.isdigit():
                    desc = f"Every day at {hr_f.zfill(2)}:{min_f.zfill(2)}"
                elif min_f == "0" and hr_f == "*/1":
                    desc = "Every hour"
                elif min_f.startswith("*/"):
                    desc = f"Every {min_f[2:]} minutes"
                else:
                    desc = f"Cron: {schedule}"
        except Exception:
            pass

        return {"schedule": schedule, "command": command, "owner": owner, "description": desc, "source": source}

    for fpath in crontab_files:
        if os.path.isfile(fpath):
            try:
                with open(fpath) as f:
                    for line in f:
                        job = parse_line(line, fpath, is_system=(fpath != "/var/spool/cron/crontabs/root"))
                        if job:
                            jobs.append(job)
            except Exception:
                pass

    if os.path.isdir(cron_d):
        for fname in os.listdir(cron_d):
            fpath = os.path.join(cron_d, fname)
            if os.path.isfile(fpath):
                try:
                    with open(fpath) as f:
                        for line in f:
                            job = parse_line(line, fpath, is_system=True)
                            if job:
                                jobs.append(job)
                except Exception:
                    pass

    return jobs



def _run_git(repo, args):
    if not repo or not os.path.isdir(repo):
        return ""
    try:
        return subprocess.check_output(["git", "-C", repo, *args], text=True, stderr=subprocess.DEVNULL, timeout=2).strip()
    except Exception:
        return ""


def _repo_info(repo):
    exists = bool(repo and os.path.isdir(repo))
    info = {
        "path": repo,
        "exists": exists,
        "branch": "",
        "dirty": False,
        "last_commit": "",
        "last_commit_ts": None,
        "language": "",
    }
    if not exists:
        return info

    info["branch"] = _run_git(repo, ["rev-parse", "--abbrev-ref", "HEAD"])
    info["dirty"] = bool(_run_git(repo, ["status", "--porcelain"]))
    info["last_commit"] = _run_git(repo, ["log", "-1", "--pretty=%h %s"])
    ts = _run_git(repo, ["log", "-1", "--pretty=%ct"])
    if ts.isdigit():
        info["last_commit_ts"] = int(ts)

    markers = [
        ("go.mod", "Go"),
        ("Cargo.toml", "Rust"),
        ("package.json", "Node"),
        ("pyproject.toml", "Python"),
        ("pubspec.yaml", "Flutter/Dart"),
    ]
    for marker, lang in markers:
        if os.path.exists(os.path.join(repo, marker)):
            info["language"] = lang
            break
    return info


def _markdown_title(fpath):
    try:
        with open(fpath, encoding="utf-8", errors="replace") as f:
            for _ in range(16):
                line = f.readline()
                if not line:
                    break
                line = line.strip()
                if line.startswith("#"):
                    title = line.lstrip("#").strip()
                    if title:
                        return title
    except Exception:
        pass
    name = os.path.splitext(os.path.basename(fpath))[0]
    return "README" if name.lower() == "readme" else name


def _markdown_docs_in_root(root, group, group_key, prefix, editable):
    docs = []
    root = os.path.abspath(root)
    if not os.path.isdir(root):
        return docs

    for current_root, dirs, files in os.walk(root):
        rel_root = os.path.relpath(current_root, root)
        depth = 0 if rel_root == "." else rel_root.count(os.sep) + 1
        dirs[:] = [d for d in dirs if d not in PROJECT_DOC_SKIP_DIRS and not d.startswith(".")]
        if depth >= 4:
            dirs[:] = []

        for fname in files:
            if not fname.lower().endswith(".md"):
                continue
            fpath = os.path.join(current_root, fname)
            rel_path = os.path.relpath(fpath, root)
            try:
                stat = os.stat(fpath)
            except Exception:
                continue
            docs.append({
                "group": group,
                "group_key": group_key,
                "path": f"{prefix}/{rel_path}".replace("\\", "/"),
                "filename": rel_path.replace("\\", "/"),
                "title": _markdown_title(fpath),
                "modified_at": datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc).isoformat(),
                "size": stat.st_size,
                "editable": editable,
            })
    return docs


def _content_docs():
    docs = []
    if os.path.isdir(CONTENT_DIR):
        for agent_dir in sorted(os.listdir(CONTENT_DIR)):
            agent_path = os.path.join(CONTENT_DIR, agent_dir)
            if not os.path.isdir(agent_path):
                continue
            docs.extend(_markdown_docs_in_root(
                agent_path,
                group=agent_dir,
                group_key=agent_dir,
                prefix=f"content/{agent_dir}",
                editable=True,
            ))

    config_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "workspaces.json")
    try:
        with open(config_path) as f:
            config = json.load(f)
    except Exception:
        config = {"workspaces": []}

    for ws in config.get("workspaces", []):
        repo = ws.get("repo", "")
        docs.extend(_markdown_docs_in_root(
            repo,
            group=ws.get("name") or ws.get("label") or ws.get("key") or "workspace",
            group_key=ws.get("key") or ws.get("name") or ws.get("label") or "workspace",
            prefix=f"workspace/{ws.get('key') or ws.get('name') or 'workspace'}",
            editable=False,
        ))

    docs.sort(key=lambda d: ((d.get("group") or "").lower(), (d.get("title") or "").lower(), d.get("path") or ""))
    return docs


def _session_matches_workspace(row, terms):
    text = " ".join(str(row.get(k) or "") for k in ("title", "id", "source", "model")).lower()
    return any(term.lower() in text for term in terms if term)


def _task_matches_workspace(row, terms, repo_path=""):
    title = str(row.get("title") or "").strip().lower()
    notes = str(row.get("notes") or "").strip().lower()
    text = f"{title}\n{notes}"
    repo_name = os.path.basename(repo_path.rstrip("/")) if repo_path else ""
    strong_terms = []
    for term in terms:
        term = str(term or "").strip().lower()
        if len(term) < 3:
            continue
        strong_terms.append(term)
    if repo_name:
        strong_terms.append(repo_name.lower())
    strong_terms = list(dict.fromkeys(strong_terms))
    for term in strong_terms:
        if title.startswith(term + ":") or title.startswith(term + " —") or title.startswith(term + "-"):
            return True
        if re.search(rf"\b{re.escape(term)}\b", text):
            return True
    return False


def _task_timestamp(row):
    for key in ("updated_at", "created_at"):
        stamp = row.get(key)
        if not stamp:
            continue
        try:
            return datetime.fromisoformat(str(stamp)).timestamp()
        except Exception:
            continue
    return None


def _annotate_recent_sessions(recent, tasks):
    annotated = []
    task_rows = []
    for task in tasks:
        ts = _task_timestamp(task)
        if ts is None:
            continue
        task_rows.append((ts, task))
    for row in recent:
        item = dict(row)
        title = str(item.get("title") or "").strip()
        display_title = title or str(item.get("id") or "").strip()
        if not title and item.get("source") in ("cli", "cron"):
            started_at = item.get("started_at")
            nearest = None
            nearest_delta = None
            if started_at is not None:
                for ts, task in task_rows:
                    delta = abs(float(started_at) - ts)
                    if nearest_delta is None or delta < nearest_delta:
                        nearest = task
                        nearest_delta = delta
            if nearest and nearest_delta is not None and nearest_delta <= 1800:
                task_title = str(nearest.get("title") or "").strip()
                if task_title:
                    display_title = task_title
        item["display_title"] = display_title
        annotated.append(item)
    return annotated


def _board_tasks():
    conn = safe_read_db(BOARD_DB)
    if not conn:
        return []
    try:
        tasks = [dict(r) for r in conn.execute(
            "SELECT id, title, status, priority, notes, pr_url, created_at, updated_at FROM tasks ORDER BY COALESCE(updated_at, created_at) DESC"
        ).fetchall()]
        dep_map = {}
        for r in conn.execute("SELECT task_id, depends_on FROM task_deps").fetchall():
            dep_map.setdefault(r["task_id"], []).append(r["depends_on"])

        now = datetime.now(timezone.utc)
        status_map = {t["id"]: t["status"] for t in tasks}

        for t in tasks:
            t["depends_on"] = dep_map.get(t["id"], [])
            t["blocked"] = any(
                dep_id not in status_map or
                status_map[dep_id] not in ("review", "done")
                for dep_id in t["depends_on"]
            )

            # Compute staleness for in_progress tasks
            if t["status"] == "in_progress":
                claim_dt = _worker_claim_time(t.get("notes", ""))
                updated_dt = _parse_iso_ts(t.get("updated_at") or t.get("created_at"))
                age_dt = claim_dt or updated_dt
                stale_seconds = None
                if age_dt:
                    stale_seconds = max(0, int((now - age_dt).total_seconds()))
                t["claimed_at"] = claim_dt.isoformat() if claim_dt else None
                t["stale_seconds"] = stale_seconds
                t["stale"] = bool(stale_seconds is not None and stale_seconds > 2 * 60 * 60)
            else:
                t["claimed_at"] = None
                t["stale_seconds"] = None
                t["stale"] = False

        return tasks
    except Exception:
        return []
    finally:
        conn.close()


def _resolve_content_request(requested):
    requested = (requested or "").replace("\\", "/")
    if requested.startswith("content/"):
        rel = requested[len("content/"):]
        agent_dir, _, rel_path = rel.partition("/")
        if not agent_dir or not rel_path:
            return None
        return {
            "base_dir": os.path.join(CONTENT_DIR, agent_dir),
            "rel_path": rel_path,
            "editable": True,
        }

    if requested.startswith("workspace/"):
        rel = requested[len("workspace/"):]
        ws_key, _, rel_path = rel.partition("/")
        if not ws_key or not rel_path:
            return None
        config_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "workspaces.json")
        try:
            with open(config_path) as f:
                config = json.load(f)
        except Exception:
            config = {"workspaces": []}
        for ws in config.get("workspaces", []):
            if ws.get("key") == ws_key:
                return {
                    "base_dir": ws.get("repo", ""),
                    "rel_path": rel_path,
                    "editable": False,
                }
    return None


def _safe_path_under(base_dir, rel_path):
    base_dir = os.path.abspath(base_dir)
    candidate = os.path.abspath(os.path.normpath(os.path.join(base_dir, rel_path)))
    if candidate != base_dir and not candidate.startswith(base_dir + os.sep):
        return None
    return candidate


def _safe_read_text(base_dir, rel_path):
    candidate = _safe_path_under(base_dir, rel_path)
    if not candidate or not os.path.isfile(candidate):
        return None
    with open(candidate, encoding="utf-8", errors="replace") as f:
        return f.read()


def _serve_content_asset(handler, requested, src):
    resolved = _resolve_content_request(requested)
    if not resolved:
        handler.send_json({"error": "Invalid document path"}, 403)
        return
    src = (src or "").strip().replace("\\", "/")
    if not src or src.startswith(("http://", "https://", "data:", "blob:")):
        handler.send_json({"error": "Unsupported asset path"}, 400)
        return
    doc_dir = os.path.dirname(resolved["rel_path"])
    asset_rel = os.path.normpath(os.path.join(doc_dir, src)).replace("\\", "/")
    asset_path = _safe_path_under(resolved["base_dir"], asset_rel)
    if not asset_path or not os.path.isfile(asset_path):
        handler.send_json({"error": "Asset not found"}, 404)
        return
    mime, _ = mimetypes.guess_type(asset_path)
    handler._serve_static(asset_path, mime or "application/octet-stream")


def _looks_like_session_id(value):
    text = str(value or "").strip()
    return bool(re.fullmatch(r"\d{8}_\d{6}_[0-9a-f]+", text))


_AGENT_FOLDER_RE = re.compile(r"\bsession in (.+?)\s*$", re.IGNORECASE)


def _agent_sessions_by_folder(cutoff=None):
    """Map lowercased working-folder name -> {"sessions": {session_id: last_ts}, "latest": (ts, task)}
    for non-Hermes agents.

    Claude Code and Antigravity report their task as "<Agent> session in <folder>".
    Hermes is excluded because its sessions are already counted from state.db.
    """
    out = {}
    if not os.path.isfile(AGENT_UPDATES_DB):
        return out
    conn = safe_read_db(AGENT_UPDATES_DB)
    if not conn:
        return out
    try:
        params = []
        where = "WHERE agent_type != 'hermes'"
        if cutoff:
            where += " AND received_at >= ?"
            params.append(datetime.fromtimestamp(cutoff, timezone.utc).isoformat())
        rows = conn.execute(
            f"SELECT session_id, task, MAX(received_at) FROM agent_updates {where} GROUP BY session_id, task",
            params,
        ).fetchall()
    except Exception:
        return out
    finally:
        conn.close()
    for session_id, task, last in rows:
        m = _AGENT_FOLDER_RE.search(str(task or ""))
        if not m or not session_id:
            continue
        ts = _parse_iso_ts(last)
        folder = m.group(1).strip().lower()
        bucket = out.setdefault(folder, {"sessions": {}, "latest": (0, "")})
        stamp = ts.timestamp() if ts else 0
        bucket["sessions"][session_id] = max(bucket["sessions"].get(session_id, 0), stamp)
        if stamp > bucket["latest"][0]:
            bucket["latest"] = (stamp, str(task))
    return out


def _commit_count(repo, cutoff=None):
    args = ["rev-list", "--count", "--no-merges", "HEAD"]
    if cutoff:
        args.insert(3, f"--since=@{int(cutoff)}")
    out = _run_git(repo, args)
    return int(out) if out.isdigit() else 0


def _task_stamp(t):
    stamp = t.get("updated_at") or t.get("created_at")
    if not stamp:
        return 0.0
    try:
        dt = datetime.fromisoformat(str(stamp))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return 0.0


def workspace_data(days=None):
    config_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "workspaces.json")
    try:
        with open(config_path) as f:
            config = json.load(f)
    except Exception:
        config = {"workspaces": []}

    sessions = []
    tasks = _board_tasks()
    conn = safe_read_db(DB_STATE)
    if conn:
        try:
            sessions = [dict(r) for r in conn.execute("""
                SELECT id, source, model, started_at, ended_at, message_count, tool_call_count,
                       input_tokens, output_tokens, cache_read_tokens, title
                FROM sessions
                WHERE source IN ('discord', 'cli', 'cron')
                ORDER BY started_at DESC
                LIMIT 5000
            """).fetchall()]
        except Exception:
            return {"count": 0, "messages": 0, "tokens": {"input": 0, "output": 0, "cache": 0}, "recent": [], "model_breakdown": {}, "model_tokens": {}}
        finally:
            conn.close()

    result = []
    now = time.time()
    cutoff = now - days * 86400 if days else None
    agent_sessions_all = _agent_sessions_by_folder()
    for ws in config.get("workspaces", []):
        repo_path = ws.get("repo", "")
        repo_name = os.path.basename(str(repo_path).rstrip("/")) if repo_path else ""
        terms = ws.get("terms", []) + [ws.get("key", ""), ws.get("name", ""), repo_name]
        matched_all = [s for s in sessions if _session_matches_workspace(s, terms)]
        # Counts follow the overview time frame; latest/last-activity use all history.
        matched = [s for s in matched_all if float(s.get("started_at") or 0) >= cutoff] if cutoff else matched_all
        ws_tasks = [t for t in tasks if _task_matches_workspace(t, terms, repo_path)]
        active_tasks = [t for t in ws_tasks if t.get("status") == "in_progress"]
        range_tasks = [t for t in ws_tasks if not cutoff or _task_stamp(t) >= cutoff]
        agent_info = agent_sessions_all.get(repo_name.lower(), {}) if repo_name else {}
        agent_all = agent_info.get("sessions", {})
        agent_in_range = [sid for sid, ts in agent_all.items() if not cutoff or ts >= cutoff]
        agent_last, agent_task = agent_info.get("latest", (None, ""))
        agent_last = agent_last or None
        commits = _commit_count(repo_path, cutoff)
        latest = matched_all[0] if matched_all else None
        repo = _repo_info(repo_path)
        active_task_titles = [str(t.get("title") or "").strip() for t in active_tasks if str(t.get("title") or "").strip()]
        active_task_label = ""
        if active_task_titles:
            raw_task_title = active_task_titles[0]
            ws_name = str(ws.get("name") or "").strip()
            ws_key = str(ws.get("key") or "").strip()
            lowered = raw_task_title.lower()
            if (ws_name and lowered.startswith(ws_name.lower() + ":")) or (ws_key and lowered.startswith(ws_key.lower() + ":")):
                active_task_label = raw_task_title
            else:
                active_task_label = f"{ws_name or ws_key}: {raw_task_title}"
        latest_title = str((latest or {}).get("title") or "").strip()
        latest_display_title = latest_title
        if _looks_like_session_id(latest_title) and active_task_label:
            latest_display_title = active_task_label
        # Label the most recent activity, so FOCUS's text and its "x ago" agree.
        candidates = []
        if latest and latest_display_title:
            candidates.append((float(latest.get("started_at") or 0), latest_display_title))
        if agent_last:
            agent_kind = re.sub(r"\s+session in .*$", "", agent_task or "", flags=re.IGNORECASE).strip() or "Agent"
            candidates.append((agent_last, f"{ws.get('name') or ws.get('key')}: {agent_kind} session"))
        if repo.get("last_commit_ts") and repo.get("last_commit"):
            subject = repo["last_commit"].split(" ", 1)[-1]
            candidates.append((float(repo["last_commit_ts"]), f"{ws.get('name') or ws.get('key')}: {subject}"))
        newest_label = max(candidates, key=lambda c: c[0])[1] if candidates else ""
        activity_label = active_task_label or newest_label or ws.get("name") or ws.get("key") or ""
        task_activity = 0.0
        for t in active_tasks:
            stamp = t.get("updated_at") or t.get("created_at")
            if not stamp:
                continue
            try:
                task_activity = max(task_activity, datetime.fromisoformat(str(stamp)).timestamp())
            except Exception:
                pass
        last_activity = max([v for v in [latest.get("started_at") if latest else None, task_activity or None, repo.get("last_commit_ts"), agent_last or None] if v is not None], default=None)
        stale_days = None
        if last_activity:
            stale_days = round((now - float(last_activity)) / 86400, 1)
        result.append({
            **ws,
            "repo_info": repo,
            # sessions = Hermes sessions (state.db) + Claude Code/Antigravity runs in this repo's folder
            "sessions": len(matched) + len(agent_in_range),
            "hermes_sessions": len(matched),
            "agent_sessions": len(agent_in_range),
            "commits": commits,
            "range_tasks": len(range_tasks),
            "load": len(matched) + len(agent_in_range) + commits + len(range_tasks),
            "active_tasks": len(active_tasks),
            "active_task_titles": active_task_titles,
            "active_task_label": active_task_label,
            "activity_label": activity_label,
            "messages": sum(int(s.get("message_count") or 0) for s in matched),
            "tools": sum(int(s.get("tool_call_count") or 0) for s in matched),
            "tokens": {
                "input": sum(int(s.get("input_tokens") or 0) for s in matched),
                "output": sum(int(s.get("output_tokens") or 0) for s in matched),
                "cache": sum(int(s.get("cache_read_tokens") or 0) for s in matched),
            },
            "latest_session": latest,
            "last_activity": last_activity,
            "stale_days": stale_days,
        })
    return result

def get_snapshot(days=None):
    sessions = sessions_data(days=days)
    usage = sessions["tokens"] if sessions.get("session_usage_available") else None
    return {
        "gateway": gateway_data(),
        "activity": activity_data(),
        "sessions": sessions,
        "external_agents": external_agents_data(days=days, local_tokens=usage),
        "workspaces": workspace_data(days=days),
        "vps": vps_health(),
        "worker": worker_status(),
        "crons": cron_jobs(),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass  # Suppress default logging

    def _normalize_path(self, path: str) -> str:
        if path == "/agentos":
            return "/"
        if path.startswith("/agentos/"):
            stripped = path[len("/agentos"):]
            return stripped or "/"
        return path

    def send_json(self, data, status=200):
        body = json.dumps(data, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def stream_hermes_chat(self, prompt, timeout):
        self.send_response(200)
        self.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store, no-transform")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("Connection", "close")
        self.end_headers()
        events = iter_hermes_chat(prompt, timeout)
        try:
            for event in events:
                self.wfile.write(encode_ndjson_event(event))
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            events.close()
        finally:
            self.close_connection = True

    def _ingest_authorized(self):
        if not AGENTOS_INGEST_TOKEN:
            return False
        authorization = self.headers.get("Authorization", "")
        bearer = authorization[7:].strip() if authorization.lower().startswith("bearer ") else ""
        supplied = bearer or self.headers.get("X-AgentOS-Token", "")
        return bool(supplied) and hmac.compare_digest(supplied, AGENTOS_INGEST_TOKEN)

    def _serve_static(self, path, content_type):
        if os.path.exists(path):
            with open(path, "rb") as f:
                body = f.read()
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        else:
            self.send_error(404, "Not Found")

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        parsed = urlparse(self.path)
        path = self._normalize_path(parsed.path)
        params = parse_qs(parsed.query)

        if path == "/":
            index = os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")
            self._serve_static(index, "text/html; charset=utf-8")

        elif path == "/tokens.css":
            css = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tokens.css")
            self._serve_static(css, "text/css; charset=utf-8")

        elif path == "/components.js":
            js = os.path.join(os.path.dirname(os.path.abspath(__file__)), "components.js")
            self._serve_static(js, "application/javascript; charset=utf-8")

        elif path == "/avatar/sydney.jpg":
            self._serve_static(SYDNEY_AVATAR, "image/jpeg")

        elif path == "/api/snapshot":
            params = parse_qs(urlparse(self.path).query)
            days = None
            if "tf" in params:
                try:
                    days = int(params["tf"][0])
                except (ValueError, IndexError):
                    days = None
            self.send_json(get_snapshot(days=days))

        elif path == "/api/agents":
            try:
                limit = int(params.get("limit", ["100"])[0])
            except (TypeError, ValueError):
                limit = 100
            self.send_json(external_agents_data(limit))

        elif path == "/events":
            params = parse_qs(urlparse(self.path).query)
            days = None
            try:
                days = int(params["tf"][0]) if "tf" in params else None
            except (ValueError, IndexError):
                days = None
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            try:
                while True:
                    data = json.dumps(get_snapshot(days=days or None), default=str)
                    self.wfile.write(f"data: {data}\n\n".encode())
                    self.wfile.flush()
                    time.sleep(5)
            except Exception:
                pass

        elif path == "/api/board":
            self.send_json(_board_tasks())

        elif path == "/api/content":
            self.send_json(_content_docs())

        elif path == "/api/content/get":
            requested = params.get("path", [""])[0]
            if not requested:
                self.send_json({"error": "Missing path parameter"}, 400)
                return
            resolved = _resolve_content_request(requested)
            if not resolved:
                self.send_json({"error": "File not found"}, 404)
                return
            content = _safe_read_text(resolved["base_dir"], resolved["rel_path"])
            if content is None:
                self.send_json({"error": "File not found"}, 404)
                return
            self.send_json({"content": content, "path": requested, "editable": bool(resolved["editable"])})
            return

        elif path == "/api/content/asset":
            requested = params.get("path", [""])[0]
            src = params.get("src", [""])[0]
            _serve_content_asset(self, requested, src)
            return

        elif path == "/api/board/summary":
            tasks = _board_tasks()
            pending = [t for t in tasks if t["status"] == "pending"]
            in_progress = [t for t in tasks if t["status"] == "in_progress"]
            review = [t for t in tasks if t["status"] == "review"]
            blocked = [t for t in tasks if t.get("blocked")]
            self.send_json({
                "total": len(tasks),
                "pending": len(pending),
                "in_progress": len(in_progress),
                "review": len(review),
                "blocked": len(blocked),
                "tasks": [
                    {"id": t["id"], "title": t["title"], "status": t["status"],
                     "priority": t["priority"], "blocked": t.get("blocked", False),
                     "depends_on": t.get("depends_on", []), "pr_url": t.get("pr_url", "")}
                    for t in tasks
                ],
            })

        elif path == "/api/worker/status":
            self.send_json(worker_status())

        elif path == "/api/worker/log":
            self.send_json(worker_log_tail(params.get("lines", ["120"])[0]))

        elif path == "/api/cron/jobs":
            self.send_json({"jobs": hermes_cron_jobs()})

        else:
            self.send_error(404)

    def do_POST(self):
        parsed = urlparse(self.path)
        path = self._normalize_path(parsed.path)
        content_length = int(self.headers.get("Content-Length", 0))
        try:
            body = json.loads(self.rfile.read(content_length)) if content_length > 0 else {}
        except (json.JSONDecodeError, UnicodeDecodeError):
            self.send_json({"error": "Invalid JSON body"}, 400)
            return

        if path == "/api/agents/update":
            if not AGENTOS_INGEST_TOKEN:
                self.send_json({"error": "Agent ingestion is not configured"}, 503)
                return
            if not self._ingest_authorized():
                self.send_json({"error": "Unauthorized"}, 401)
                return
            try:
                result = record_agent_update(body)
            except ValueError as exc:
                self.send_json({"error": str(exc)}, 400)
                return
            self.send_json({"ok": True, **result}, 201 if result["created"] else 200)

        elif path == "/api/board":
            task = {
                "id": str(uuid.uuid4()),
                "title": body.get("title", ""),
                "status": normalize_board_status(body.get("status", "pending")),
                "priority": body.get("priority", "medium"),
                "notes": body.get("notes", ""),
                "pr_url": body.get("pr_url", ""),
                "created_at": datetime.now(timezone.utc).isoformat(),
                "updated_at": None,
            }
            conn = sqlite3.connect(BOARD_DB)
            conn.execute("INSERT INTO tasks (id, title, status, priority, notes, pr_url, created_at) VALUES (?,?,?,?,?,?,?)",
                (task["id"], task["title"], task["status"], task["priority"], task["notes"], task["pr_url"], task["created_at"]))
            conn.commit()
            conn.close()
            self.send_json(task, 201)

        elif path == "/api/board/update":
            task_id = parse_qs(parsed.query).get("id", [""])[0]
            if not task_id:
                self.send_json({"error": "Missing id"}, 400)
                return
            conn = sqlite3.connect(BOARD_DB)
            fields = []
            values = []
            for key in ("title", "status", "priority", "notes", "pr_url"):
                if key in body:
                    fields.append(f"{key} = ?")
                    if key == "status":
                        values.append(normalize_board_status(body[key]))
                    else:
                        values.append(body[key])
            if fields:
                fields.append("updated_at = ?")
                values.append(datetime.now(timezone.utc).isoformat())
                values.append(task_id)
                conn.execute(f"UPDATE tasks SET {', '.join(fields)} WHERE id = ?", values)
                conn.commit()
            conn.close()
            self.send_json({"ok": True})

        elif path == "/api/board/set-pr":
            task_id = body.get("id", "")
            pr_url = body.get("pr_url", "")
            if not task_id:
                self.send_json({"error": "Missing id"}, 400)
                return
            conn = sqlite3.connect(BOARD_DB)
            conn.execute("UPDATE tasks SET pr_url = ?, updated_at = ? WHERE id = ?",
                (pr_url, datetime.now(timezone.utc).isoformat(), task_id))
            conn.commit()
            conn.close()
            self.send_json({"ok": True})

        elif path == "/api/board/delete":
            task_id = parse_qs(parsed.query).get("id", [""])[0]
            if not task_id:
                self.send_json({"error": "missing id"}, 400)
                return
            conn = sqlite3.connect(BOARD_DB)
            conn.execute("DELETE FROM tasks WHERE id = ?", (task_id,))
            conn.commit()
            conn.close()
            self.send_json({"ok": True})

        elif path == "/api/content/save":
            requested = body.get("path", "")
            content = body.get("content", "")
            if not requested or not requested.startswith("content/"):
                self.send_json({"error": "Read-only document"}, 403)
                return
            requested = requested.replace("\\", "/")
            rel = requested[len("content/"):]
            agent_dir, _, rel_path = rel.partition("/")
            if not agent_dir or not rel_path:
                self.send_json({"error": "Invalid path"}, 403)
                return
            base_dir = os.path.abspath(os.path.join(CONTENT_DIR, agent_dir))
            os.makedirs(base_dir, exist_ok=True)
            candidate = os.path.abspath(os.path.normpath(os.path.join(base_dir, rel_path)))
            if candidate != base_dir and not candidate.startswith(base_dir + os.sep):
                self.send_json({"error": "Invalid path"}, 403)
                return
            os.makedirs(os.path.dirname(candidate), exist_ok=True)
            with open(candidate, "w", encoding="utf-8") as f:
                f.write(content)
            self.send_json({"ok": True})

        elif path == "/api/board/deps/add":
            task_id = body.get("task_id", "")
            depends_on = body.get("depends_on", "")
            if not task_id or not depends_on:
                self.send_json({"error": "Missing task_id or depends_on"}, 400)
                return
            conn = sqlite3.connect(BOARD_DB)
            try:
                conn.execute("INSERT OR IGNORE INTO task_deps (task_id, depends_on) VALUES (?, ?)", (task_id, depends_on))
                conn.commit()
            except Exception as e:
                conn.close()
                self.send_json({"error": str(e)}, 500)
                return
            conn.close()
            self.send_json({"ok": True})

        elif path == "/api/board/deps/remove":
            task_id = body.get("task_id", "")
            depends_on = body.get("depends_on", "")
            if not task_id or not depends_on:
                self.send_json({"error": "Missing task_id or depends_on"}, 400)
                return
            conn = sqlite3.connect(BOARD_DB)
            conn.execute("DELETE FROM task_deps WHERE task_id = ? AND depends_on = ?", (task_id, depends_on))
            conn.commit()
            conn.close()
            self.send_json({"ok": True})

        elif path == "/api/worker/start":
            self.send_json(start_worker())

        elif path == "/api/worker/stop":
            self.send_json(stop_worker())

        elif path == "/api/worker/toggle":
            self.send_json(stop_worker() if worker_status().get("running") else start_worker())

        elif path == "/api/worker/reset-task":
            self.send_json(reset_stale_task(body.get("id", "")))

        elif path == "/api/hermes/chat/stream":
            self.stream_hermes_chat(body.get("prompt", ""), body.get("timeout", 240))

        elif path == "/api/hermes/chat":
            self.send_json(run_hermes_chat(body.get("prompt", ""), body.get("timeout", 240)))

        elif path == "/api/cron/remove":
            job_id = body.get("id", "")
            if not job_id:
                self.send_json({"error": "Missing job id"}, 400)
                return
            jobs_file = os.path.join(HERMES_HOME, "cron", "jobs.json")
            if not os.path.isfile(jobs_file):
                self.send_json({"error": "No cron jobs file"}, 404)
                return
            try:
                with open(jobs_file) as f:
                    data = json.load(f)
            except Exception:
                self.send_json({"error": "Cannot read jobs.json"}, 500)
                return
            data["jobs"] = [j for j in data.get("jobs", []) if j.get("id") != job_id]
            with open(jobs_file, "w") as f:
                json.dump(data, f, indent=2)
            self.send_json({"ok": True})

        elif path == "/api/cron/toggle":
            job_id = body.get("id", "")
            if not job_id:
                self.send_json({"error": "Missing job id"}, 400)
                return
            jobs_file = os.path.join(HERMES_HOME, "cron", "jobs.json")
            if not os.path.isfile(jobs_file):
                self.send_json({"error": "No cron jobs file"}, 404)
                return
            try:
                with open(jobs_file) as f:
                    data = json.load(f)
            except Exception:
                self.send_json({"error": "Cannot read jobs.json"}, 500)
                return
            for job in data.get("jobs", []):
                if job.get("id") == job_id:
                    job["enabled"] = not job.get("enabled", True)
                    break
            with open(jobs_file, "w") as f:
                json.dump(data, f, indent=2)
            self.send_json({"ok": True})

        else:
            self.send_error(404)

    def do_OPTIONS(self):
        self.send_response(200)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization, X-AgentOS-Token")
        self.end_headers()


if __name__ == "__main__":
    init_board_db()
    init_agent_updates_db()
    os.makedirs(CONTENT_DIR, exist_ok=True)
    for agent in ["orchestrator", "analyst", "writer", "marketer", "coder"]:
        os.makedirs(os.path.join(CONTENT_DIR, agent), exist_ok=True)

    server = ThreadingHTTPServer(("0.0.0.0", 8888), DashboardHandler)
    print("Dashboard server running on http://0.0.0.0:8888")
    server.serve_forever()

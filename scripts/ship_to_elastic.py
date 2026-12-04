#!/usr/bin/env python3
"""Ship AgentOS Mission Control data to evilapi's Elasticsearch (agentos-* indices).

Run every 5 minutes by systemd/agentos-elastic-ship.timer. Sends:
  * agent events from agent-updates.db (new rows since the last run),
  * Hermes sessions from ~/.hermes/state.db (all on the first run, then those
    started in the last 3 days, since their counters keep growing),
  * Hermes cron runs from ~/.hermes/cron/output/*/*.md (new files),
  * git commits of every workspace repo (full history on the first run, then the
    last 7 days each run; ids are repo:sha, so repeats overwrite),
  * a metrics snapshot: host, worker, board, agents, and one doc per workspace.

Credentials: AGENTOS_ES_PASSWORD for the write-only agentos_writer user, from
~/.config/agentos/elastic.env (EnvironmentFile of the service). The index
template, role and user come from evilapi's elk/agentos-setup.py.

Prompt text is never shipped: an event's task is kept only when it matches the
generic labels the reporters send ("Claude Code session in <folder>",
"Handling cli request", ...). Older Hermes events that carried prompt text
are shipped without it.
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import re
import sqlite3
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
AGENT_DB = Path(os.environ.get("AGENTOS_AGENT_UPDATES_DB", ROOT / "agent-updates.db"))
BOARD_DB = ROOT / "board.db"
WORKSPACES = ROOT / "workspaces.json"
HERMES_HOME = Path(os.environ.get("HERMES_HOME", Path.home() / ".hermes"))
STATE_DB = HERMES_HOME / "state.db"
CRON_OUTPUT = HERMES_HOME / "cron" / "output"
JOBS = HERMES_HOME / "cron" / "jobs.json"
STATE = Path(os.environ.get("AGENTOS_ELASTIC_STATE", Path.home() / ".local/state/agentos-elastic/state.json"))
ES = os.environ.get("AGENTOS_ES_URL", "http://127.0.0.1:9200")
SNAPSHOT = os.environ.get("AGENTOS_SNAPSHOT_URL", "http://127.0.0.1:8888/api/snapshot?tf=1")
SESSION_LOOKBACK_S = 3 * 86400
BATCH = 1000

SAFE_TASK = re.compile(
    r"^(?:(?:Claude Code|Antigravity|Codex|Hermes) session in \S.*"
    r"|Handling \w+ request|Codex turn \w+|Claude Code session)$")
FOLDER = re.compile(r"\bsession in (.+?)\s*$", re.IGNORECASE)


def log(msg: str) -> None:
    print(f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} {msg}", flush=True)


def iso(ts: float | int | None) -> str | None:
    if ts in (None, ""):
        return None
    return datetime.fromtimestamp(float(ts), timezone.utc).isoformat()


def month_index(prefix: str, ts_iso: str) -> str:
    return f"agentos-{prefix}-{ts_iso[:4]}.{ts_iso[5:7]}"


def ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


class Elastic:
    def __init__(self, url: str, password: str):
        self.url = url.rstrip("/")
        self.auth = "Basic " + base64.b64encode(f"agentos_writer:{password}".encode()).decode()

    def bulk(self, actions: list[tuple[str, str, dict]]) -> int:
        """actions: (index, id, doc). Returns the number indexed; raises on any item error."""
        done = 0
        for start in range(0, len(actions), BATCH):
            chunk = actions[start:start + BATCH]
            body = "".join(json.dumps({"index": {"_index": idx, "_id": doc_id}}) + "\n" + json.dumps(doc) + "\n"
                           for idx, doc_id, doc in chunk)
            req = urllib.request.Request(f"{self.url}/_bulk", data=body.encode(), method="POST",
                                         headers={"Authorization": self.auth,
                                                  "Content-Type": "application/x-ndjson"})
            with urllib.request.urlopen(req, timeout=60) as resp:
                out = json.load(resp)
            if out.get("errors"):
                errs = [i["index"]["error"] for i in out["items"] if "error" in i["index"]][:3]
                raise RuntimeError(f"bulk errors: {json.dumps(errs)[:500]}")
            done += len(chunk)
        return done


def workspace_folders() -> dict[str, str]:
    try:
        workspaces = json.loads(WORKSPACES.read_text()).get("workspaces", [])
    except Exception:
        return {}
    return {Path(w["repo"]).name.lower(): w.get("key", "") for w in workspaces if w.get("repo")}


def agent_events(state: dict) -> list[tuple[str, str, dict]]:
    if not AGENT_DB.exists():
        return []
    last_id = int(state.get("agent_events_last_id", 0))
    folders = workspace_folders()
    conn = ro(AGENT_DB)
    rows = conn.execute("SELECT * FROM agent_updates WHERE id > ? ORDER BY id", (last_id,)).fetchall()
    conn.close()
    actions = []
    for r in rows:
        # Imported Hermes history is already in Elasticsearch as hermes_session
        # documents (scripts/import_backfill.py); shipping it again as events
        # would count those tokens twice.
        if r["status"] == "backfill" and r["event_id"].startswith("backfill:hermes:"):
            continue
        task = r["task"] or ""
        try:
            meta = json.loads(r["metadata_json"] or "{}")
        except Exception:
            meta = {}
        heartbeat = r["event_type"] == "heartbeat"
        raw = {k: int(r[k] or 0) for k in ("input_tokens", "output_tokens", "cache_read_tokens", "cache_creation_tokens")}
        # Hermes heartbeats repeat the turn's running total (the final event has
        # it too), so they count as zero here; the raw value is kept apart.
        tokens = {"input": 0, "output": 0, "cache_read": 0, "cache_creation": 0, "total": 0} if heartbeat else {
            "input": raw["input_tokens"], "output": raw["output_tokens"],
            "cache_read": raw["cache_read_tokens"], "cache_creation": raw["cache_creation_tokens"],
            "total": raw["input_tokens"] + raw["output_tokens"]}
        m = FOLDER.search(task)
        folder = m.group(1).strip() if m else None
        doc = {
            "@timestamp": r["received_at"], "kind": "agent_event",
            "agent": {"id": r["agent_id"], "name": r["agent_name"], "type": r["agent_type"],
                      "host": meta.get("host") or meta.get("hostname") or r["agent_id"].split(":", 1)[-1]},
            "event": {"type": r["event_type"], "status": r["status"]},
            "model": r["model"] or None, "session_id": r["session_id"] or None,
            "platform": meta.get("platform"),
            "task": task if SAFE_TASK.match(task) else None,
            "folder": folder, "workspace": folders.get((folder or "").lower()) or None,
            "tokens": tokens, "cost_usd": float(r["cost_usd"] or 0), "turns": int(r["turns"] or 0),
            "duration_ms": int(r["duration_ms"] or 0),
        }
        if heartbeat:
            doc["heartbeat_running_tokens"] = raw["input_tokens"] + raw["output_tokens"]
        if r["status"] == "backfill":
            doc["backfill"] = True
        actions.append((month_index("agent-events", r["received_at"]), r["event_id"], doc))
    if rows:
        state["_pending_agent_events_last_id"] = rows[-1]["id"]
    return actions


def hermes_sessions(state: dict) -> list[tuple[str, str, dict]]:
    if not STATE_DB.exists():
        return []
    conn = ro(STATE_DB)
    cols = {r[1] for r in conn.execute("PRAGMA table_info(sessions)")}
    want = [c for c in ("id", "source", "model", "started_at", "ended_at", "end_reason", "message_count",
                        "tool_call_count", "api_call_count", "input_tokens", "output_tokens", "cache_read_tokens",
                        "cache_write_tokens", "reasoning_tokens", "title") if c in cols]
    where, params = "", []
    if state.get("sessions_backfilled"):
        where, params = "WHERE started_at >= ?", [time.time() - SESSION_LOOKBACK_S]
    rows = conn.execute(f"SELECT {', '.join(want)} FROM sessions {where}", params).fetchall()
    conn.close()
    actions = []
    for r in rows:
        r = dict(r)
        started = iso(r.get("started_at"))
        if not started:
            continue
        sid = r["id"]
        cron_job = sid.split("_")[1] if sid.startswith("cron_") and sid.count("_") >= 2 else None
        tokens = {"input": int(r.get("input_tokens") or 0), "output": int(r.get("output_tokens") or 0),
                  "cache_read": int(r.get("cache_read_tokens") or 0),
                  "cache_creation": int(r.get("cache_write_tokens") or 0),
                  "reasoning": int(r.get("reasoning_tokens") or 0)}
        tokens["total"] = tokens["input"] + tokens["output"]
        ended = iso(r.get("ended_at"))
        doc = {
            "@timestamp": started, "kind": "hermes_session", "session_id": sid,
            "agent": {"id": "hermes:docker01", "type": "hermes", "host": "docker01"},
            "source": r.get("source"), "model": r.get("model"), "title": r.get("title"),
            "ended_at": ended, "end_reason": r.get("end_reason"),
            "duration_ms": int((float(r["ended_at"]) - float(r["started_at"])) * 1000) if ended else None,
            "messages": int(r.get("message_count") or 0), "tool_calls": int(r.get("tool_call_count") or 0),
            "api_calls": int(r.get("api_call_count") or 0), "tokens": tokens,
            "cron": {"job_id": cron_job} if cron_job else None,
        }
        actions.append((month_index("hermes-sessions", started), sid, doc))
    state["_pending_sessions_backfilled"] = True
    return actions


HEADER = re.compile(r"^\*\*(Job ID|Run Time|Mode|Status|Schedule):\*\*\s*(.+?)\s*$", re.MULTILINE)


def cron_runs(state: dict) -> list[tuple[str, str, dict]]:
    if not CRON_OUTPUT.is_dir():
        return []
    since = float(state.get("cron_mtime", 0))
    newest = since
    names = {}
    try:
        doc = json.loads(JOBS.read_text())
        names = {j["id"]: j.get("name") for j in (doc.get("jobs", []) if isinstance(doc, dict) else doc)}
    except Exception:
        pass
    actions = []
    for path in CRON_OUTPUT.glob("*/*.md"):
        mtime = path.stat().st_mtime
        if mtime <= since:
            continue
        newest = max(newest, mtime)
        text = path.read_text(errors="replace")
        head = dict(HEADER.findall(text[:2000]))
        title = text.splitlines()[0] if text else ""
        job_id = head.get("Job ID") or path.parent.name
        try:
            ts = datetime.strptime(head["Run Time"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).isoformat()
        except Exception:
            ts = iso(mtime)
        response = text.split("## Response", 1)[1].strip() if "## Response" in text else ""
        status_line = (head.get("Status") or "").lower()
        if "(FAILED)" in title or "failed" in status_line:
            status = "failed"
        elif "silent" in status_line or response == "[SILENT]":
            status = "silent"
        else:
            status = "posted"
        name = re.sub(r"^# Cron Job:\s*|\s*\(FAILED\)\s*$", "", title).strip() or names.get(job_id)
        doc = {"@timestamp": ts, "kind": "cron_run",
               "cron": {"job_id": job_id, "job_name": names.get(job_id) or name, "status": status,
                        "mode": "script" if "no_agent" in (head.get("Mode") or "") else "agent",
                        "schedule": head.get("Schedule"), "output_chars": len(response)}}
        actions.append((month_index("cron-runs", ts), f"{job_id}-{path.stem}", doc))
    state["_pending_cron_mtime"] = newest
    return actions


def commits(state: dict) -> list[tuple[str, str, dict]]:
    import subprocess
    try:
        workspaces = json.loads(WORKSPACES.read_text()).get("workspaces", [])
    except Exception:
        return []
    since = [] if not state.get("commits_backfilled") else ["--since=7 days ago"]
    actions = []
    for ws in workspaces:
        repo = Path(ws.get("repo") or "")
        if not (repo / ".git").exists():
            continue
        try:
            out = subprocess.check_output(
                ["git", "-C", str(repo), "log", "HEAD", "--no-merges", *since,
                 "--format=%H%x1f%at%x1f%ct%x1f%an%x1f%s"],
                text=True, stderr=subprocess.DEVNULL, timeout=60)
        except Exception:
            continue
        for line in out.splitlines():
            parts = line.split("\x1f")
            if len(parts) != 5:
                continue
            sha, authored, committed, author, subject = parts
            ts = iso(int(authored))
            actions.append((month_index("commits", ts), f"{repo.name}:{sha}", {
                "@timestamp": ts, "kind": "commit", "workspace": ws.get("key"),
                "workspace_name": ws.get("name"), "repo": repo.name, "sha": sha,
                "committed_at": iso(int(committed)),
                "author": author, "subject": subject[:300]}))
    state["_pending_commits_backfilled"] = True
    return actions


def metrics() -> list[tuple[str, str, dict]]:
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    ts = now.isoformat()
    with urllib.request.urlopen(SNAPSHOT, timeout=30) as resp:
        snap = json.load(resp)
    vps = snap.get("vps") or {}
    worker = snap.get("worker") or {}
    agents = (snap.get("external_agents") or {}).get("agents") or []
    board = {"pending": 0, "in_progress": 0, "review": 0}
    try:
        conn = ro(BOARD_DB)
        for status, n in conn.execute("SELECT status, COUNT(*) FROM tasks GROUP BY status"):
            board[status] = n
        conn.close()
    except Exception:
        pass
    stamp = now.strftime("%Y%m%dT%H%M")
    out = [(month_index("metrics", ts), f"host-{stamp}", {
        "@timestamp": ts, "kind": "host",
        "host": {"name": "docker01", "cpu_pct": vps.get("cpu"), "ram_pct": vps.get("ram_pct"),
                 "disk_pct": vps.get("disk_pct")},
        "worker": {"running": bool(worker.get("running")), "busy": bool(worker.get("current_task"))},
        "board": board, "agents_live": sum(1 for a in agents if a.get("active")),
    })]
    for w in snap.get("workspaces") or []:
        repo = w.get("repo_info") or {}
        out.append((month_index("metrics", ts), f"ws-{w.get('key')}-{stamp}", {
            "@timestamp": ts, "kind": "workspace", "workspace": w.get("key"),
            "workspace_name": w.get("name"),
            "ws": {"commits_24h": w.get("commits", 0), "sessions_24h": w.get("sessions", 0),
                   "agent_sessions_24h": w.get("agent_sessions", 0), "tasks_24h": w.get("range_tasks", 0),
                   "load_24h": w.get("load", 0), "active_tasks": w.get("active_tasks", 0),
                   "dirty": bool(repo.get("dirty")), "branch": repo.get("branch")},
        }))
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dry-run", action="store_true", help="build documents and print counts, ship nothing")
    args = ap.parse_args()
    password = os.environ.get("AGENTOS_ES_PASSWORD", "")
    if not password and not args.dry_run:
        log("AGENTOS_ES_PASSWORD is not set")
        return 2
    state = json.loads(STATE.read_text()) if STATE.exists() else {}
    parts = {"agent_events": agent_events(state), "hermes_sessions": hermes_sessions(state),
             "cron_runs": cron_runs(state), "commits": commits(state)}
    try:
        parts["metrics"] = metrics()
    except Exception as exc:  # the dashboard being down shouldn't stop the rest
        log(f"metrics skipped: {exc}")
    if args.dry_run:
        for name, actions in parts.items():
            log(f"dry run: {name} {len(actions)} docs" + (f", e.g. {json.dumps(actions[0][2])[:300]}" if actions else ""))
        return 0
    es = Elastic(ES, password)
    for name, actions in parts.items():
        if actions:
            log(f"{name}: {es.bulk(actions)} docs")
    # Advance the cursors only after everything was accepted.
    for key in [k for k in state if k.startswith("_pending_")]:
        state[key.removeprefix("_pending_")] = state.pop(key)
    STATE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2))
    tmp.replace(STATE)
    return 0


if __name__ == "__main__":
    sys.exit(main())

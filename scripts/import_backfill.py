#!/usr/bin/env python3
"""Import backfill_local_history.py output into AgentOS's agent-updates.db.

Reads the _bulk NDJSON that backfill_local_history.py prints (on stdin) and adds
one agent_updates row per document, with status "backfill", so the dashboard's
agent cards and workspace counts include history from before live reporting.
INSERT OR IGNORE on the event id makes re-runs harmless.

  python3 backfill_local_history.py --host mercury --reported reported.json \\
    | ssh docker01 'python3 ~/repos/agentos-mission-control/scripts/import_backfill.py'

Event ids match the Elasticsearch document ids the backfill used, so the
Elasticsearch shipper overwrites rather than duplicates them. Hermes rows
(backfill:hermes:...) are not re-shipped: Elasticsearch already has those as
hermes_session documents.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DB = Path(os.environ.get("AGENTOS_AGENT_UPDATES_DB", ROOT / "agent-updates.db"))


def norm(ts: str) -> str:
    """ISO timestamp in the dashboard's format (UTC, microseconds, +00:00)."""
    m = re.match(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?(Z|[+-]\d\d:\d\d)?$", ts.strip())
    if not m:
        raise ValueError(f"unrecognised timestamp {ts!r}")
    base, frac, tz = m.groups()
    tz = "+00:00" if tz in (None, "Z") else tz
    # Python 3.9 only parses 3 or 6 fraction digits.
    return datetime.fromisoformat(f"{base}.{((frac or '') + '000000')[:6]}{tz}").astimezone(timezone.utc).isoformat()


def main() -> int:
    lines = [l for l in sys.stdin.read().splitlines() if l.strip()]
    rows = []
    for i in range(0, len(lines) - 1, 2):
        meta = json.loads(lines[i])["index"]
        doc = json.loads(lines[i + 1])
        ts = norm(doc["@timestamp"])
        agent = doc["agent"]
        tok = doc.get("tokens") or {}
        if doc.get("kind") == "hermes_session":
            event_id = f"backfill:{agent['id']}:{doc['session_id']}"
            event_type, task = "task", f"Handling {doc.get('source') or 'Hermes'} request"
            name = f"Hermes on {agent.get('host')}"
            turns = int(doc.get("api_calls") or 0)
            platform = doc.get("source")
        else:
            event_id = meta["_id"]
            event_type, task = "usage", doc.get("task") or ""
            name = agent.get("name") or agent["id"]
            turns = int(doc.get("turns") or 0)
            platform = None
        meta_json = {"backfill": True, "host": agent.get("host")}
        if platform:
            meta_json["platform"] = platform
        rows.append((event_id, agent["id"], name, agent["type"], event_type, "backfill", task,
                     doc.get("model") or "", doc.get("session_id") or "",
                     int(tok.get("input") or 0), int(tok.get("output") or 0),
                     int(tok.get("cache_read") or 0), int(tok.get("cache_creation") or 0),
                     0.0, turns, 0, ts, ts, json.dumps(meta_json)))
    conn = sqlite3.connect(DB)
    before = conn.total_changes
    conn.executemany(
        """INSERT OR IGNORE INTO agent_updates (event_id, agent_id, agent_name, agent_type, event_type, status,
               task, model, session_id, input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens,
               cost_usd, turns, duration_ms, occurred_at, received_at, metadata_json)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""", rows)
    conn.commit()
    added = conn.total_changes - before
    conn.close()
    print(f"read {len(rows)} backfill documents, added {added} rows to {DB}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Backfill AgentOS Elasticsearch with agent history from this machine's local files.

One-off (safe to re-run: documents have fixed ids). Reads, read-only:
  * Claude Code transcripts  ~/.claude/projects/*/*.jsonl   (message.usage per assistant message)
  * Codex sessions           ~/.codex/sessions/**/*.jsonl    (token_count running totals)
  * Antigravity transcripts  ~/.gemini/antigravity-cli/brain/*/.system_generated/logs/transcript.jsonl
  * Hermes sessions          ~/.hermes/state.db
and prints Elasticsearch _bulk NDJSON on stdout: one agent_event doc per
session per day (event.status "backfill") and one hermes_session doc per
Hermes session. Nothing is sent from here; pipe it to the AgentOS host, which
holds the write credentials, e.g.

  ssh docker01 '~/repos/agentos-mission-control/scripts/report_sessions.sh' > reported.json
  python3 backfill_local_history.py --host mercury --reported reported.json \\
    | ssh docker01 'set -a; . ~/.config/agentos/elastic.env; set +a; curl -s -u "agentos_writer:$AGENTOS_ES_PASSWORD" \\
        -H "Content-Type: application/x-ndjson" --data-binary @- http://127.0.0.1:9200/_bulk'

--reported is a JSON object {agent_id: [session ids]} of sessions already reported
live; those are skipped so nothing is counted twice (the live hooks send a
session's earlier messages the first time they fire). Only usage numbers,
models, times and folder names are read out; never prompts or replies.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

HOME = Path.home()


def day_of(ts: str) -> str:
    return ts[:10]


def bucket():
    return {"input": 0, "output": 0, "cache_read": 0, "cache_creation": 0, "reasoning": 0,
            "first": None, "last": None, "models": defaultdict(int), "folder": None, "turns": 0}


def add(b, ts, model, inp, out, cr=0, cc=0, rs=0, folder=None):
    b["input"] += inp; b["output"] += out; b["cache_read"] += cr; b["cache_creation"] += cc; b["reasoning"] += rs
    b["turns"] += 1
    b["first"] = min(b["first"] or ts, ts); b["last"] = max(b["last"] or ts, ts)
    if model:
        b["models"][model] += inp + out
    if folder:
        b["folder"] = folder


def claude() -> dict:
    out = defaultdict(bucket)  # (session, day) -> bucket
    for path in (HOME / ".claude/projects").glob("*/*.jsonl"):
        seen = {}
        try:
            fh = path.open(encoding="utf-8", errors="replace")
        except OSError:
            continue
        with fh:
            for line in fh:
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                m = e.get("message") if isinstance(e.get("message"), dict) else None
                if e.get("type") != "assistant" or not m or not m.get("usage") or not m.get("id"):
                    continue
                # One message spans several entries; keep its last (complete) usage.
                seen[m["id"]] = (e.get("timestamp"), m.get("model"), m["usage"], e.get("sessionId") or path.stem,
                                 e.get("cwd"))
        for ts, model, u, sid, cwd in seen.values():
            if not ts or model == "<synthetic>":
                continue
            add(out[(sid, day_of(ts))], ts, model, int(u.get("input_tokens") or 0), int(u.get("output_tokens") or 0),
                int(u.get("cache_read_input_tokens") or 0), int(u.get("cache_creation_input_tokens") or 0),
                folder=Path(cwd).name if cwd else None)
    return out


def codex() -> dict:
    out = defaultdict(bucket)
    for path in (HOME / ".codex/sessions").rglob("*.jsonl"):
        sid, cwd, model, prev = path.stem, None, None, {}
        try:
            fh = path.open(encoding="utf-8", errors="replace")
        except OSError:
            continue
        with fh:
            for line in fh:
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                p = e.get("payload") or {}
                if e.get("type") == "session_meta":
                    sid = p.get("id") or sid
                    cwd = p.get("cwd")
                elif e.get("type") == "turn_context":
                    model = p.get("model") or model
                elif p.get("type") == "token_count":
                    tot = (p.get("info") or {}).get("total_token_usage") or {}
                    if not tot or not e.get("timestamp"):
                        continue
                    d = {k: max(0, int(tot.get(k) or 0) - int(prev.get(k) or 0)) for k in tot}
                    prev = tot
                    if not any(d.values()):
                        continue
                    # OpenAI's input_tokens includes the cached part; count uncached
                    # input like Claude's input_tokens does.
                    cached = d.get("cached_input_tokens", 0)
                    add(out[(sid, day_of(e["timestamp"]))], e["timestamp"], model,
                        max(0, d.get("input_tokens", 0) - cached), d.get("output_tokens", 0), cached,
                        d.get("cache_write_input_tokens", 0), d.get("reasoning_output_tokens", 0),
                        folder=Path(cwd).name if cwd else None)
    return out


def antigravity() -> dict:
    out = defaultdict(bucket)
    for path in (HOME / ".gemini/antigravity-cli/brain").glob("*/.system_generated/logs/transcript.jsonl"):
        sid = path.parents[2].name  # conversation id
        seen = set()
        with path.open(encoding="utf-8", errors="replace") as fh:
            for line in fh:
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                if e.get("type") != "PLANNER_RESPONSE" or e.get("step_index") in seen or not e.get("created_at"):
                    continue
                if e.get("input_tokens") is None and e.get("output_tokens") is None:
                    continue
                seen.add(e.get("step_index"))
                add(out[(sid, day_of(e["created_at"]))], e["created_at"], e.get("model"),
                    int(e.get("input_tokens") or 0), int(e.get("output_tokens") or 0), int(e.get("cache_read_tokens") or 0))
    return out


def iso(ts):
    return datetime.fromtimestamp(float(ts), timezone.utc).isoformat() if ts not in (None, "") else None


def emit(index: str, doc_id: str, doc: dict) -> None:
    sys.stdout.write(json.dumps({"index": {"_index": index, "_id": doc_id}}) + "\n" + json.dumps(doc) + "\n")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--host", required=True, help="host name used in agent ids, e.g. mercury")
    ap.add_argument("--reported", required=True, help="JSON {agent_id: [session ids]} already reported live")
    ap.add_argument("--workspaces", help="JSON {repo folder name: workspace key}", default="{}")
    args = ap.parse_args()
    reported = {k: set(v) for k, v in json.loads(Path(args.reported).read_text()).items()}
    folders = json.loads(args.workspaces)
    names = {"claude-code": "Claude Code", "codex": "Codex", "antigravity": "Antigravity"}
    counts = defaultdict(int)
    for agent_type, data in (("claude-code", claude()), ("codex", codex()), ("antigravity", antigravity())):
        agent_id = f"{agent_type}:{args.host}"
        skip = reported.get(agent_id, set())
        for (sid, day), b in sorted(data.items()):
            if sid in skip or not b["turns"]:
                counts[f"{agent_type} skipped (reported live)"] += 1
                continue
            model = max(b["models"], key=b["models"].get) if b["models"] else None
            ts = b["last"] if b["last"].endswith("Z") or "+" in b["last"] else b["last"] + "Z"
            ts = ts.replace("Z", "+00:00")
            doc = {"@timestamp": ts, "kind": "agent_event",
                   "agent": {"id": agent_id, "name": f"{names[agent_type]} on {args.host}", "type": agent_type,
                             "host": args.host},
                   "event": {"type": "usage", "status": "backfill"}, "model": model, "session_id": sid,
                   "folder": b["folder"], "workspace": folders.get((b["folder"] or "").lower()),
                   "task": f"{names[agent_type]} session in {b['folder']}" if b["folder"] else None,
                   "tokens": {"input": b["input"], "output": b["output"], "cache_read": b["cache_read"],
                              "cache_creation": b["cache_creation"], "reasoning": b["reasoning"],
                              "total": b["input"] + b["output"]},
                   "cost_usd": 0.0, "turns": b["turns"], "duration_ms": 0, "backfill": True}
            emit(f"agentos-agent-events-{ts[:4]}.{ts[5:7]}", f"backfill:{agent_id}:{sid}:{day}", doc)
            counts[f"{agent_type} session-days"] += 1

    db = HOME / ".hermes/state.db"
    if db.exists():
        agent_id = f"hermes:{args.host}"
        skip = reported.get(agent_id, set())
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        for r in conn.execute("SELECT * FROM sessions"):
            r = dict(r)
            started = iso(r.get("started_at"))
            if not started or r["id"] in skip:
                continue
            ended = iso(r.get("ended_at"))
            tokens = {"input": int(r.get("input_tokens") or 0), "output": int(r.get("output_tokens") or 0),
                      "cache_read": int(r.get("cache_read_tokens") or 0),
                      "cache_creation": int(r.get("cache_write_tokens") or 0),
                      "reasoning": int(r.get("reasoning_tokens") or 0)}
            tokens["total"] = tokens["input"] + tokens["output"]
            emit(f"agentos-hermes-sessions-{started[:4]}.{started[5:7]}", f"{args.host}:{r['id']}", {
                "@timestamp": started, "kind": "hermes_session", "session_id": r["id"],
                "agent": {"id": agent_id, "type": "hermes", "host": args.host},
                "source": r.get("source"), "model": r.get("model"), "title": r.get("title"),
                "ended_at": ended, "messages": int(r.get("message_count") or 0),
                "tool_calls": int(r.get("tool_call_count") or 0), "api_calls": int(r.get("api_call_count") or 0),
                "tokens": tokens, "backfill": True})
            counts["hermes sessions"] += 1
        conn.close()
    print(json.dumps(dict(counts)), file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())

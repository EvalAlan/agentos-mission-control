#!/usr/bin/env python3
"""Keep workspace clones current: fetch, then fast-forward when it is safe.

Reads workspaces.json and, for each repo, runs `git fetch --prune` and then
`git merge --ff-only @{u}` on the current branch. A repo is left alone when:
  - it is the dashboard's own repo (pulling would change live code),
  - its working tree has changes (worker tasks land in review dirty on purpose),
  - its branch has no upstream, or has local commits the upstream lacks.
Never resets, rebases, stashes or switches branches. Python 3.9 compatible.
"""
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CONFIG = ROOT / "workspaces.json"
TIMEOUT = 120


def git(repo, *args):
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True, text=True, timeout=TIMEOUT,
        env={"GIT_TERMINAL_PROMPT": "0", "GIT_SSH_COMMAND": "ssh -o BatchMode=yes -o ConnectTimeout=15",
             "PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": str(Path.home())},
    )
    return proc.returncode, (proc.stdout + proc.stderr).strip()


def sync(repo):
    repo = Path(repo).expanduser()
    if not (repo / ".git").exists():
        return "skip: not a git repo"
    if repo.resolve() == ROOT:
        return "skip: dashboard repo (not auto-pulled)"
    rc, out = git(repo, "fetch", "--prune", "--quiet")
    if rc:
        lines = [l for l in out.splitlines() if l.strip()]
        return "error: fetch failed: " + (lines[0] if lines else "unknown")
    rc, out = git(repo, "status", "--porcelain")
    if rc or out:
        return "skip: working tree has changes"
    rc, branch = git(repo, "symbolic-ref", "--short", "-q", "HEAD")
    if rc:
        return "skip: detached HEAD"
    rc, _ = git(repo, "rev-parse", "--abbrev-ref", "@{u}")
    if rc:
        return "skip: %s has no upstream" % branch
    rc, counts = git(repo, "rev-list", "--left-right", "--count", "HEAD...@{u}")
    if rc:
        return "error: " + counts
    ahead, behind = (int(n) for n in counts.split())
    if behind == 0:
        return "ok: %s up to date" % branch
    if ahead:
        return "skip: %s diverged (%d ahead, %d behind)" % (branch, ahead, behind)
    before = git(repo, "rev-parse", "--short", "HEAD")[1]
    rc, out = git(repo, "merge", "--ff-only", "--quiet", "@{u}")
    if rc:
        return "error: fast-forward failed: " + out
    after = git(repo, "rev-parse", "--short", "HEAD")[1]
    return "pulled: %s %s..%s (%d commits)" % (branch, before, after, behind)


def main():
    stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    try:
        workspaces = json.loads(CONFIG.read_text()).get("workspaces", [])
    except Exception as exc:
        print("%s error: cannot read %s: %s" % (stamp, CONFIG, exc))
        return 1
    failed = False
    seen = set()
    for ws in workspaces:
        repo = ws.get("repo")
        if not repo or repo in seen:
            continue
        seen.add(repo)
        try:
            result = sync(repo)
        except Exception as exc:  # one bad repo must not stop the rest
            result = "error: %s" % exc
        failed |= result.startswith("error")
        print("%s %s: %s" % (stamp, ws.get("key") or repo, result))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

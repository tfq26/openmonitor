#!/usr/bin/env python3
import json
import os
import re, math, os, subprocess, threading, time, urllib.parse, urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

KEY = os.environ.get("OPENROUTER_API_KEY", "").strip()
MGMT = os.environ.get("OPENROUTER_MGMT_KEY", "").strip()
TS_IP = subprocess.check_output(["tailscale", "ip", "-4"], text=True).splitlines()[0].strip()

STATE_DIR = Path.home() / ".local" / "share"
STATE_DIR.mkdir(parents=True, exist_ok=True)
CTRL_FILE = STATE_DIR / "ahamkara-control.json"
RUNS_FILE = STATE_DIR / "ahamkara-runs.json"
INTRA_FILE = STATE_DIR / "ahamkara-intraday.json"
ACTIVE_JOBS_FILE = Path.home() / ".local/share/ahamkara-active-jobs.json"

def load_active_jobs():
    try:
        if ACTIVE_JOBS_FILE.exists():
            d = json.loads(ACTIVE_JOBS_FILE.read_text())
            if isinstance(d, dict):
                return d
    except Exception:
        pass
    return {}

def save_active_jobs():
    try:
        ACTIVE_JOBS_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = ACTIVE_JOBS_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(ACTIVE_JOBS))
        tmp.replace(ACTIVE_JOBS_FILE)
    except Exception:
        pass

ACTIVE_JOBS = load_active_jobs()
INTRA_LOCK = threading.Lock()

def load_json(p, default):
    if p.exists():
        try: return json.loads(p.read_text())
        except Exception: pass
    return default

def save_json(p, obj): p.write_text(json.dumps(obj))

def load_ctrl(): return load_json(CTRL_FILE, {"mode": "auto", "daily_cap": 5.0})
def save_ctrl(c): save_json(CTRL_FILE, c)
def load_runs(): return load_json(RUNS_FILE, [])
def save_runs(r): save_json(RUNS_FILE, r[-500:])


def _live_issue_ids():
    import subprocess
    ids = set()
    try:
        out = subprocess.check_output(
            ["pgrep", "-af", r"ship-wave\.sh|ship\.sh"],
            timeout=2, stderr=subprocess.DEVNULL
        ).decode("utf-8", "ignore")
        for ln in out.splitlines():
            for pat in (r"ship-wave\.sh\s+(\d+):", r"ship\.sh\s+(\d+)\b"):
                m = re.search(pat, ln)
                if m:
                    ids.add(m.group(1))
    except Exception:
        pass
    return ids

def _pid_alive(pid):
    try:
        if not pid:
            return False
        os.kill(int(pid), 0)
        return True
    except Exception:
        return False

def _stage_from_step(step_text):
    s = str(step_text or "").lower()
    if "merge" in s or "push" in s:
        return "merge"
    if "visual" in s or "stage 3" in s or "snap" in s:
        return "visual_qa"
    if "qa" in s or "test" in s:
        return "qa"
    if "format" in s or "fmt" in s:
        return "format"
    if "cod" in s or "attempt" in s:
        return "coding"
    if "init" in s or "worktree" in s:
        return "init"
    return ""

def prune_jobs(now):
    changed = False
    live_ids = _live_issue_ids()
    # Deduplicate by issue_id, keeping the newest entry
    by_issue = {}
    for jid, j in list(ACTIVE_JOBS.items()):
        iid = str(j.get("issue_id") or "")
        if not iid:
            continue
        prev = by_issue.get(iid)
        if prev is None or float(j.get("started_at", 0)) >= float(prev[1].get("started_at", 0)):
            if prev is not None:
                ACTIVE_JOBS.pop(prev[0], None)
                changed = True
            by_issue[iid] = (jid, j)
        else:
            ACTIVE_JOBS.pop(jid, None)
            changed = True

    for jid in list(ACTIVE_JOBS.keys()):
        j = ACTIVE_JOBS[jid]
        age = now - float(j.get("started_at", now))
        iid = str(j.get("issue_id") or "")
        pid = j.get("pid")
        is_aborted = j.get("abort") and (now - float(j.get("aborted_at", now))) > 15
        is_too_old = age > 7200
        # Evict ghost jobs once PID is dead (or no matching ship process after 30s)
        is_dead = False
        if pid and not _pid_alive(pid):
            is_dead = True
        elif age > 30 and iid and iid not in live_ids:
            is_dead = True
        if is_aborted or is_too_old or is_dead:
            ACTIVE_JOBS.pop(jid, None)
            changed = True
    if changed:
        save_active_jobs()

def build_agent_diagnostics(runs_all, active_jobs):
    ag_map = defaultdict(lambda: {"total": 0, "shipped": 0, "att1": 0, "dur": 0})
    fail_reasons = defaultdict(int)
    for r in runs_all:
        ag = r.get("agent") or "unknown"
        ag_map[ag]["total"] += 1
        ok = (r.get("rc") == 0 or r.get("status") == "shipped")
        if ok:
            ag_map[ag]["shipped"] += 1
            if int(r.get("attempts", 0) or 0) == 1:
                ag_map[ag]["att1"] += 1
        else:
            reason = r.get("reason") or r.get("status") or f"exit-{r.get('rc', '?')}"
            fail_reasons[str(reason)] += 1
        ag_map[ag]["dur"] += int(r.get("duration_sec", 0) or 0)

    agent_stats = {
        ag: {
            "shipped": v["shipped"],
            "total": v["total"],
            "ship_rate": round(v["shipped"] / v["total"], 3) if v["total"] else 0.0,
            "att1_rate": round(v["att1"] / v["total"], 3) if v["total"] else 0.0,
            "avg_sec": v["dur"] // v["total"] if v["total"] else 0,
        }
        for ag, v in sorted(ag_map.items())
    }

    bottlenecks = []
    avgs = [s["avg_sec"] for s in agent_stats.values() if s["total"] >= 3 and s["avg_sec"] > 0]
    med_avg = sorted(avgs)[len(avgs) // 2] if avgs else 600
    for ag, s in agent_stats.items():
        if s["total"] >= 3:
            if s["avg_sec"] > max(900, med_avg * 1.8):
                bottlenecks.append(f"{ag} avg {s['avg_sec']}s (>1.8x median {med_avg}s)")
            if s["att1_rate"] > 0 and s["att1_rate"] < 0.6:
                bottlenecks.append(f"{ag} att-1 pass rate {int(s['att1_rate']*100)}% ({s['total']} runs)")
    for rsn, cnt in sorted(fail_reasons.items(), key=lambda x: x[1], reverse=True)[:3]:
        if cnt >= 2:
            bottlenecks.append(f"{cnt}x {rsn} failures")
    for j in active_jobs:
        av = agent_stats.get(j.get("agent", ""), {}).get("avg_sec") or 600
        j["stuck"] = bool(j.get("elapsed", 0) > max(600, av * 2))
        if j["stuck"]:
            bottlenecks.append(f"stuck live job #{j.get('issue_id')} ({j.get('agent')}, {j.get('elapsed')}s)")
    return agent_stats, dict(fail_reasons), bottlenecks


_OC_CACHE = {"ts": 0.0, "active": [], "recent": []}

def _parse_issue_num(title):
    import re as _re
    m = _re.search(r"#(\d+)", title or "")
    return m.group(1) if m else ""

def fetch_opencode_sessions():
    import subprocess
    now = time.time()
    if now - _OC_CACHE["ts"] < 5.0:
        return _OC_CACHE["active"], _OC_CACHE["recent"]
    active, recent = [], []
    try:
        oc_bin = str(Path.home() / ".local/bin/opencode")
        if not Path(oc_bin).exists():
            oc_bin = "opencode"
        act_raw = subprocess.check_output(
            [oc_bin, "api", "GET", "/api/session/active"],
            timeout=3, stderr=subprocess.DEVNULL
        ).decode("utf-8", "ignore")
        act_data = json.loads(act_raw).get("data", {})
        active_ids = set(act_data.keys()) if isinstance(act_data, dict) else set()

        ses_raw = subprocess.check_output(
            [oc_bin, "api", "GET", "/api/session"],
            timeout=4, stderr=subprocess.DEVNULL
        ).decode("utf-8", "ignore")
        ses_data = json.loads(ses_raw)
        items = ses_data if isinstance(ses_data, list) else ses_data.get("sessions", ses_data.get("data", []))
        now_ms = now * 1000.0
        for s in items[:15]:
            if not isinstance(s, dict):
                continue
            t = s.get("time") or {}
            busy = float(t.get("busy") or 0)
            idle = float(t.get("idle") or 0)
            sid = str(s.get("id") or "")
            is_active = (sid in active_ids) or (busy > 0 and busy > idle)
            title = str(s.get("title") or sid)
            cost = float(s.get("cost") or 0.0)
            elapsed = max(0, int((now_ms - busy) / 1000.0)) if is_active and busy > 0 else 0
            dur = max(0, int((idle - busy) / 1000.0)) if (busy > 0 and idle >= busy) else elapsed
            entry = {
                "id": sid,
                "title": title,
                "issue_id": _parse_issue_num(title),
                "agent": str(s.get("agent") or "opencode"),
                "model": str((s.get("model") or {}).get("id") or ""),
                "cost": round(cost, 4),
                "outcome": "running" if is_active else str(s.get("outcome") or "idle"),
                "active": is_active,
                "elapsed": elapsed,
                "duration_sec": dur,
                "updated_ms": int(t.get("updated") or 0),
                "directory": str((s.get("location") or {}).get("directory") or ""),
            }
            if is_active:
                active.append(entry)
            recent.append(entry)
    except Exception:
        pass
    _OC_CACHE.update({"ts": now, "active": active, "recent": recent[:8]})
    return active, recent[:8]


STAGE_ORDER = ["init", "coding", "format", "qa", "visual_qa", "merge"]

def _infer_stage_from_log(text, fallback=""):
    t = text.lower()
    markers = [
        ("merge", ["attempt_locked_merge", "squash-merge", "pushed to origin", "pushing to"]),
        ("visual_qa", ["stage 3", "visual qa", "snap.sh", "analyze-gameplay"]),
        ("qa", ["running ", "qa.sh", "all tests passed", "stage 1", "stage 2"]),
        ("format", ["auto-format", "fmt.sh"]),
        ("coding", ["codex exec", "opencode run", "attempt 1", "attempt 2", "attempt 3"]),
        ("init", ["worktree", "creating worktree"]),
    ]
    best_pos, best_stage = -1, fallback
    for stage, keys in markers:
        for k in keys:
            pos = t.rfind(k)
            if pos > best_pos:
                best_pos = pos
                best_stage = stage
    return best_stage

def _infer_attempt_from_text(text):
    hits = re.findall(r"attempt\s+(\d+)\s*(?:/|\))", str(text or ""), re.I)
    return int(hits[-1]) if hits else 0

def _tail_log_info(log_path):
    try:
        lp = Path(log_path)
        if not lp.exists():
            return None, None, None, 0
        st = lp.stat()
        age = max(0, int(time.time() - st.st_mtime))
        size = st.st_size
        with lp.open("rb") as f:
            if size > 16000:
                f.seek(size - 16000)
            chunk = f.read().decode("utf-8", "ignore")
        lines = [ln.strip() for ln in chunk.splitlines() if ln.strip() and not ln.strip().startswith("===")]
        last_line = lines[-1][:140] if lines else ""
        stage = _infer_stage_from_log(chunk, fallback="")
        att = _infer_attempt_from_text(chunk)
        return stage, last_line, age, att
    except Exception:
        return None, None, None, 0

def _find_latest_ship_log(issue_id):
    if not issue_id:
        return None
    log_dir = Path.home() / "Projects/Ahamkara/logs"
    if not log_dir.exists():
        return None
    cands = list(log_dir.glob(f"ship-{issue_id}-*.log")) + list(log_dir.glob(f"qa-{issue_id}-*.log"))
    if not cands:
        return None
    cands.sort(key=lambda x: x.stat().st_mtime, reverse=True)
    return str(cands[0])

def _discover_live_ship_jobs(existing):
    import subprocess
    found = []
    seen = {str(j.get("issue_id", "")) for j in existing}
    try:
        out = subprocess.check_output(["pgrep", "-af", "ship-wave\\.sh|ship\\.sh"], timeout=2, stderr=subprocess.DEVNULL).decode("utf-8", "ignore")
        for ln in out.splitlines():
            m = re.search(r"ship-wave\.sh\s+(\d+):([A-Za-z0-9_-]+)", ln)
            if not m:
                m = re.search(r"ship\.sh\s+(\d+)\s+([A-Za-z0-9_-]+)", ln)
            if not m:
                continue
            iid, agent = m.group(1), m.group(2)
            if iid in seen:
                continue
            seen.add(iid)
            lp = _find_latest_ship_log(iid)
            slug = f"issue-{iid}"
            elapsed = 0
            if lp:
                pm = re.search(rf"(?:ship|qa)-{iid}-(.+?)-\d{{8}}T", Path(lp).name)
                if pm:
                    slug = pm.group(1)
                try:
                    elapsed = max(0, int(time.time() - Path(lp).stat().st_ctime))
                except Exception:
                    elapsed = 0
            found.append({
                "job_id": f"auto-{iid}",
                "issue_id": iid,
                "slug": slug,
                "agent": agent,
                "stage": "coding",
                "attempt": 1,
                "elapsed": elapsed,
                "log_file": lp,
                "abort": False,
                "auto": True,
            })
    except Exception:
        pass
    return found

def enrich_jobs_with_logs(jobs):
    out = list(jobs) + _discover_live_ship_jobs(jobs)
    for j in out:
        # Derive stage from explicit step label if stage is missing
        if not j.get("stage"):
            derived = _stage_from_step(j.get("step", ""))
            if derived:
                j["stage"] = derived
        lp = _find_latest_ship_log(str(j.get("issue_id", ""))) or j.get("log_file")
        if lp:
            j["log_file"] = lp
            inferred, last_line, age, att = _tail_log_info(lp)
            # Only trust log-inferred stage if log is fresh (updated since job started)
            started = float(j.get("started_at") or 0)
            try:
                log_mtime = Path(lp).stat().st_mtime
            except Exception:
                log_mtime = 0
            if inferred and (j.get("auto") or log_mtime >= started - 5):
                j["stage"] = inferred
            if last_line is not None and (j.get("auto") or log_mtime >= started - 5):
                j["last_line"] = last_line
            if age is not None:
                j["log_age_sec"] = age
                j["stalled"] = age > 180
            if att > int(j.get("attempt") or 0):
                j["attempt"] = att
        if not j.get("stage"):
            j["stage"] = "coding"
    return out

_OC_CACHE = {"ts": 0.0, "active": [], "recent": []}

def _parse_issue_num(title):
    import re as _re
    m = _re.search(r"#(\d+)", title or "")
    return m.group(1) if m else ""

def fetch_opencode_sessions():
    import subprocess
    now = time.time()
    if now - _OC_CACHE["ts"] < 5.0:
        return _OC_CACHE["active"], _OC_CACHE["recent"]
    active, recent = [], []
    try:
        oc_bin = str(Path.home() / ".local/bin/opencode")
        if not Path(oc_bin).exists():
            oc_bin = "opencode"
        act_raw = subprocess.check_output(
            [oc_bin, "api", "GET", "/api/session/active"],
            timeout=3, stderr=subprocess.DEVNULL
        ).decode("utf-8", "ignore")
        act_data = json.loads(act_raw).get("data", {})
        active_ids = set(act_data.keys()) if isinstance(act_data, dict) else set()

        ses_raw = subprocess.check_output(
            [oc_bin, "api", "GET", "/api/session"],
            timeout=4, stderr=subprocess.DEVNULL
        ).decode("utf-8", "ignore")
        ses_data = json.loads(ses_raw)
        items = ses_data if isinstance(ses_data, list) else ses_data.get("sessions", ses_data.get("data", []))
        now_ms = now * 1000.0
        for s in items[:15]:
            if not isinstance(s, dict):
                continue
            t = s.get("time") or {}
            busy = float(t.get("busy") or 0)
            idle = float(t.get("idle") or 0)
            sid = str(s.get("id") or "")
            is_active = (sid in active_ids) or (busy > 0 and busy > idle)
            title = str(s.get("title") or sid)
            cost = float(s.get("cost") or 0.0)
            elapsed = max(0, int((now_ms - busy) / 1000.0)) if is_active and busy > 0 else 0
            dur = max(0, int((idle - busy) / 1000.0)) if (busy > 0 and idle >= busy) else elapsed
            entry = {
                "id": sid,
                "title": title,
                "issue_id": _parse_issue_num(title),
                "agent": str(s.get("agent") or "opencode"),
                "model": str((s.get("model") or {}).get("id") or ""),
                "cost": round(cost, 4),
                "outcome": "running" if is_active else str(s.get("outcome") or "idle"),
                "active": is_active,
                "elapsed": elapsed,
                "duration_sec": dur,
                "updated_ms": int(t.get("updated") or 0),
                "directory": str((s.get("location") or {}).get("directory") or ""),
            }
            if is_active:
                active.append(entry)
            recent.append(entry)
    except Exception:
        pass
    _OC_CACHE.update({"ts": now, "active": active, "recent": recent[:8]})
    return active, recent[:8]


STAGE_ORDER = ["init", "coding", "format", "qa", "visual_qa", "merge"]

def _infer_stage_from_log(text, fallback="coding"):
    t = text.lower()
    if "attempt_locked_merge" in t or "squash-merge" in t or "pushed to origin" in t or "pushing to" in t:
        return "merge"
    if "stage 3" in t or "visual qa" in t or "snap.sh" in t or "analyze-gameplay" in t:
        return "visual_qa"
    if "running " in t and "qa.sh" in t or "all tests passed" in t or "stage 1" in t or "stage 2" in t:
        return "qa"
    if "auto-format" in t or "fmt.sh" in t:
        return "format"
    if "codex exec" in t or "opencode run" in t or "attempt 1" in t or "attempt 2" in t or "attempt 3" in t:
        return "coding"
    return fallback

def _tail_log_info(log_path):
    try:
        lp = Path(log_path)
        if not lp.exists():
            return None, None, None
        st = lp.stat()
        age = max(0, int(time.time() - st.st_mtime))
        size = st.st_size
        with lp.open("rb") as f:
            if size > 12000:
                f.seek(size - 12000)
            chunk = f.read().decode("utf-8", "ignore")
        lines = [ln.strip() for ln in chunk.splitlines() if ln.strip() and not ln.strip().startswith("===")]
        last_line = lines[-1][:140] if lines else ""
        stage = _infer_stage_from_log(chunk)
        return stage, last_line, age
    except Exception:
        return None, None, None

def _find_latest_ship_log(issue_id):
    if not issue_id:
        return None
    log_dir = Path.home() / "Projects/Ahamkara/logs"
    if not log_dir.exists():
        return None
    matches = sorted(log_dir.glob(f"ship-{issue_id}-*.log"), key=lambda x: x.stat().st_mtime, reverse=True)
    return str(matches[0]) if matches else None

def _discover_live_ship_jobs(existing):
    import subprocess
    found = []
    seen = {str(j.get("issue_id", "")) for j in existing}
    try:
        out = subprocess.check_output(["pgrep", "-af", "ship-wave\\.sh|ship\\.sh"], timeout=2, stderr=subprocess.DEVNULL).decode("utf-8", "ignore")
        for ln in out.splitlines():
            m = re.search(r"ship-wave\.sh\s+(\d+):([A-Za-z0-9_-]+)", ln)
            if not m:
                m = re.search(r"ship\.sh\s+(\d+)\s+([A-Za-z0-9_-]+)", ln)
            if not m:
                continue
            iid, agent = m.group(1), m.group(2)
            if iid in seen:
                continue
            seen.add(iid)
            lp = _find_latest_ship_log(iid)
            slug = f"issue-{iid}"
            elapsed = 0
            if lp:
                pm = re.search(rf"ship-{iid}-(.+?)-\d{{8}}T", Path(lp).name)
                if pm:
                    slug = pm.group(1)
                try:
                    elapsed = max(0, int(time.time() - Path(lp).stat().st_ctime))
                except Exception:
                    elapsed = 0
            found.append({
                "job_id": f"auto-{iid}",
                "issue_id": iid,
                "slug": slug,
                "agent": agent,
                "stage": "coding",
                "attempt": 1,
                "elapsed": elapsed,
                "log_file": lp,
                "abort": False,
                "auto": True,
            })
    except Exception:
        pass
    return found

def enrich_jobs_with_logs(jobs):
    out = list(jobs) + _discover_live_ship_jobs(jobs)
    for j in out:
        lp = j.get("log_file") or _find_latest_ship_log(str(j.get("issue_id", "")))
        if lp:
            j["log_file"] = lp
            inferred, last_line, age = _tail_log_info(lp)
            if inferred and (not j.get("stage") or j.get("auto") or STAGE_ORDER.index(inferred) >= STAGE_ORDER.index(j["stage"]) if j.get("stage") in STAGE_ORDER else True):
                j["stage"] = inferred
            if last_line is not None:
                j["last_line"] = last_line
            if age is not None:
                j["log_age_sec"] = age
                j["stalled"] = age > 180
        if not j.get("stage"):
            j["stage"] = "coding"
    return out


_RM_CACHE = {"ts": 0.0, "issues": [], "enabled": False, "repo": ""}

def _load_om_env():
    env = dict(os.environ)
    ef = Path.home() / ".config/openmonitor/env"
    if ef.exists():
        for raw in ef.read_text().splitlines():
            ln = raw.strip()
            if not ln or ln.startswith("#") or "=" not in ln:
                continue
            k, v = ln.split("=", 1)
            env.setdefault(k.strip(), v.strip().strip('"').strip("'"))
    return env

def fetch_roadmap(jobs, oc_active, recent_runs):
    now = time.time()
    env = _load_om_env()
    base = (env.get("FORGEJO_API_BASE") or "").rstrip("/")
    repo = env.get("FORGEJO_REPO") or ""
    tok = env.get("FORGEJO_TOKEN") or env.get("FORGEJO_API_TOKEN") or ""
    if not base or not repo or not tok:
        return {"enabled": False, "repo": repo, "summary": {}, "items": []}

    if now - _RM_CACHE["ts"] >= 60.0 or _RM_CACHE["repo"] != repo:
        issues = []
        try:
            page = 1
            while page <= 10:
                url = f"{base}/repos/{repo}/issues?state=all&type=issues&limit=50&page={page}"
                req = urllib.request.Request(url, headers={"Authorization": f"token {tok}", "User-Agent": "openmonitor"})
                with urllib.request.urlopen(req, timeout=5) as r:
                    raw = json.loads(r.read())
                if not isinstance(raw, list) or not raw:
                    break
                issues.extend(raw)
                if len(raw) < 50:
                    break
                page += 1
        except Exception:
            issues = _RM_CACHE["issues"]
        _RM_CACHE.update({"ts": now, "issues": issues, "enabled": True, "repo": repo})

    live_by_id = {}
    for j in jobs or []:
        iid = str(j.get("issue_id") or "")
        if iid:
            live_by_id[iid] = {"source": "build", "stage": j.get("stage") or "coding", "agent": j.get("agent") or "", "elapsed": int(j.get("elapsed") or 0)}
    for s in oc_active or []:
        iid = str(s.get("issue_id") or "")
        if iid and iid not in live_by_id:
            live_by_id[iid] = {"source": "opencode", "stage": "active", "agent": s.get("agent") or "", "elapsed": int(s.get("elapsed") or 0)}

    run_by_id = {}
    for r in recent_runs or []:
        iid = str(r.get("issue_id") or "")
        if iid and iid not in run_by_id:
            run_by_id[iid] = r

    items = []
    counts = {"in_progress": 0, "blocked": 0, "planned": 0, "shipped": 0}
    for iss in _RM_CACHE["issues"]:
        if not isinstance(iss, dict):
            continue
        num = str(iss.get("number") or "")
        if not num:
            continue
        labels = [str(lb.get("name") or "").lower() for lb in (iss.get("labels") or []) if isinstance(lb, dict)]
        is_closed = str(iss.get("state") or "") == "closed"
        live = live_by_id.get(num)
        run = run_by_id.get(num)
        if live and not is_closed:
            status = "in_progress"
        elif is_closed:
            status = "shipped"
        elif any(k in lb for lb in labels for k in ("blocked", "needs-review", "escalated")):
            status = "blocked"
        else:
            status = "planned"
        counts[status] += 1
        ms = iss.get("milestone")
        items.append({
            "id": num,
            "title": str(iss.get("title") or f"Issue #{num}"),
            "url": str(iss.get("html_url") or ""),
            "status": status,
            "milestone": str(ms.get("title") or "") if isinstance(ms, dict) else "",
            "labels": labels[:3],
            "stage": live["stage"] if live else "",
            "agent": (live["agent"] if live else (str(run.get("agent") or "") if run else "")),
            "sha": str(run.get("commit_sha") or "") if run else "",
            "duration_sec": int(run.get("duration_sec") or 0) if run else 0,
            "updated_at": str(iss.get("updated_at") or ""),
        })

    total = len(items)
    pct = round((counts["shipped"] / total) * 100) if total else 0
    return {
        "enabled": True,
        "repo": repo,
        "summary": {**counts, "total": total, "pct": pct},
        "items": items,
    }



import hashlib
import struct
import zlib

APP_VERSION = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()[:12]

ICON_SVG = (
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512">'
    '<rect width="512" height="512" rx="112" fill="#000000"/>'
    '<rect x="132" y="292" width="60" height="108" rx="18" fill="#4ade80"/>'
    '<rect x="226" y="212" width="60" height="188" rx="18" fill="#4ade80"/>'
    '<rect x="320" y="116" width="60" height="284" rx="18" fill="#fafafa"/>'
    '</svg>'
).encode("utf-8")

def _make_icon_png(size):
    # Pure Python RGBA PNG generator for crisp #000 + ascending bars logo
    def _chunk(tag, data):
        return struct.pack("!I", len(data)) + tag + data + struct.pack("!I", zlib.crc32(tag + data) & 0xffffffff)

    scale = size / 512.0
    def _in_rrect(x, y, rx, ry, rw, rh, rad):
        cx = min(max(x, rx + rad), rx + rw - rad)
        cy = min(max(y, ry + rad), ry + rh - rad)
        dx, dy = x - cx, y - cy
        return dx * dx + dy * dy <= rad * rad

    rows = bytearray()
    for py in range(size):
        rows.append(0)  # filter type 0
        y = (py + 0.5) / scale
        for px in range(size):
            x = (px + 0.5) / scale
            if _in_rrect(x, y, 132, 292, 60, 108, 18) or _in_rrect(x, y, 226, 212, 60, 188, 18):
                rows.extend((74, 222, 128, 255))   # #4ade80
            elif _in_rrect(x, y, 320, 116, 60, 284, 18):
                rows.extend((250, 250, 250, 255))  # #fafafa
            else:
                rows.extend((0, 0, 0, 255))        # #000000
    ihdr = struct.pack("!IIBBBBB", size, size, 8, 6, 0, 0, 0)
    idat = zlib.compress(bytes(rows), 9)
    return b"\x89PNG\r\n\x1a\n" + _chunk(b"IHDR", ihdr) + _chunk(b"IDAT", idat) + _chunk(b"IEND", b"")

ICON_192_PNG = _make_icon_png(192)
ICON_512_PNG = _make_icon_png(512)

MANIFEST_JSON = json.dumps({
    "name": "OpenMonitor",
    "short_name": "OpenMonitor",
    "description": "Live AI spend, tasks, and roadmap monitor",
    "start_url": "/",
    "display": "standalone",
    "background_color": "#000000",
    "theme_color": "#000000",
    "icons": [
        {"src": "/icon.svg", "sizes": "any", "type": "image/svg+xml", "purpose": "any"},
        {"src": "/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any maskable"},
        {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any maskable"},
    ],
}).encode("utf-8")

SW_JS = f"""const CACHE = "openmonitor-{APP_VERSION}";
self.addEventListener("install", (e) => {{
  self.skipWaiting();
}});
self.addEventListener("activate", (e) => {{
  e.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.filter((k) => k !== CACHE).map((k) => caches.delete(k))))
      .then(() => self.clients.claim())
  );
}});
self.addEventListener("fetch", (e) => {{
  const req = e.request;
  if (req.method !== "GET") return;
  const url = new URL(req.url);
  if (url.pathname.startsWith("/api") || url.pathname === "/sw.js" || url.pathname === "/") {{
    e.respondWith(fetch(req).catch(() => caches.match(req)));
    return;
  }}
  e.respondWith(
    fetch(req)
      .then((res) => {{
        const copy = res.clone();
        caches.open(CACHE).then((c) => c.put(req, copy)).catch(() => {{}});
        return res;
      }})
      .catch(() => caches.match(req))
  );
}});
""".encode("utf-8")

def get_json(url, bearer):
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {bearer}"})
    with urllib.request.urlopen(req, timeout=8) as r:
        return json.loads(r.read())

def record_intraday(day_val):
    now = datetime.now()
    today_local = now.strftime("%Y-%m-%d")
    with INTRA_LOCK:
        st = load_json(INTRA_FILE, {"date": today_local, "pts": []})
        if st.get("date") != today_local:
            st = {"date": today_local, "pts": []}
        pts = st.get("pts", [])
        ts = int(time.time())
        if not pts or (ts - pts[-1]["ts"] >= 60 and abs(day_val - pts[-1]["val"]) > 1e-6) or ts - pts[-1]["ts"] >= 300:
            pts.append({"ts": ts, "hr": now.hour, "val": day_val})
            st["pts"] = pts[-500:]
            save_json(INTRA_FILE, st)

def get_hourly_today():
    now = datetime.now()
    today_local = now.strftime("%Y-%m-%d")
    with INTRA_LOCK:
        st = load_json(INTRA_FILE, {"date": today_local, "pts": []})
    if st.get("date") != today_local or not st.get("pts"):
        return [{"label": f"{h:02d}:00", "usage": 0.0} for h in range(now.hour + 1)]
    pts = st["pts"]
    by_hr = defaultdict(float)
    prev_val = pts[0]["val"]
    for p in pts[1:]:
        delta = max(0.0, p["val"] - prev_val)
        by_hr[p["hr"]] += delta
        prev_val = p["val"]
    return [{"label": f"{h:02d}:00", "usage": round(by_hr.get(h, 0.0), 6)} for h in range(now.hour + 1)]

def sampler_loop():
    while True:
        if KEY:
            try:
                d = get_json("https://openrouter.ai/api/v1/key", KEY).get("data", {})
                record_intraday(float(d.get("usage_daily", 0) or 0))
            except Exception:
                pass
        time.sleep(300)

def calc_worth(usage, tokens, prompt_tok, cached_tok):
    if tokens <= 0: return 0.0
    eff_per_m = (usage / tokens) * 1_000_000.0
    cache_rate = min(1.0, cached_tok / max(prompt_tok, 1))
    return round(min(100.0, max(0.0, (100.0 / (1.0 + 0.6 * eff_per_m)) * (0.7 + 0.3 * cache_rate))), 1)

def fetch_spend():
    day = week = month = 0.0
    rem = None
    acct_credits = None
    models = {"day": [], "week": [], "month": []}
    daily_series = []
    day_target = ""
    err = ""
    if KEY:
        try:
            d = get_json("https://openrouter.ai/api/v1/key", KEY).get("data", {})
            day = float(d.get("usage_daily", 0) or 0)
            week = float(d.get("usage_weekly", 0) or 0)
            month = float(d.get("usage_monthly", 0) or 0)
            rem = float(d["limit_remaining"]) if d.get("limit_remaining") is not None else None
            record_intraday(day)
        except Exception as e:
            err = str(e)
    if MGMT:
        try:
            c = get_json("https://openrouter.ai/api/v1/credits", MGMT).get("data", {})
            acct_credits = float(c.get("total_credits", 0) or 0) - float(c.get("total_usage", 0) or 0)
        except Exception as e:
            err = (err + " | " if err else "") + f"credits: {e}"
        try:
            items = get_json("https://openrouter.ai/api/v1/activity", MGMT).get("data", [])
            all_dates = sorted({str(it.get("date", ""))[:10] for it in items if it.get("date")})
            now_utc = datetime.now(timezone.utc).date()
            today_s = now_utc.strftime("%Y-%m-%d")
            day_target = today_s if today_s in all_dates else (all_dates[-1] if all_dates else today_s)
            week_s = (now_utc - timedelta(days=6)).strftime("%Y-%m-%d")
            prev_week_s = (now_utc - timedelta(days=13)).strftime("%Y-%m-%d")

            def empty(): return {"usage": 0.0, "reqs": 0, "tokens": 0, "ptok": 0, "ctok": 0}
            buckets = {"day": defaultdict(empty), "week": defaultdict(empty), "month": defaultdict(empty), "prev_week": defaultdict(empty), "prior_days": defaultdict(empty)}
            by_date = defaultdict(float)

            for it in items:
                m = it.get("model") or it.get("model_permaslug") or "unknown"
                dt = str(it.get("date", ""))[:10]
                u = float(it.get("usage", 0) or 0)
                rq = int(it.get("requests", 0) or 0)
                pt = int(it.get("prompt_tokens", 0) or 0)
                ct = int(it.get("cached_tokens", 0) or 0)
                tk = pt + int(it.get("completion_tokens", 0) or 0) + int(it.get("reasoning_tokens", 0) or 0)
                if dt: by_date[dt] += u
                targets = ["month"]
                if dt >= week_s: targets.append("week")
                elif dt >= prev_week_s: targets.append("prev_week")
                if dt == day_target: targets.append("day")
                elif dt and dt < day_target: targets.append("prior_days")
                for bk in targets:
                    buckets[bk][m]["usage"] += u; buckets[bk][m]["reqs"] += rq
                    buckets[bk][m]["tokens"] += tk; buckets[bk][m]["ptok"] += pt; buckets[bk][m]["ctok"] += ct

            daily_series = [{"date": d_k, "usage": by_date[d_k]} for d_k in sorted(by_date.keys())]
            if buckets["prev_week"]:
                cur_rank = {m: i for i, (m, _) in enumerate(sorted(buckets["week"].items(), key=lambda x: x[1]["usage"], reverse=True))}
                prev_rank = {m: i for i, (m, _) in enumerate(sorted(buckets["prev_week"].items(), key=lambda x: x[1]["usage"], reverse=True))}
            else:
                cur_rank = {m: i for i, (m, _) in enumerate(sorted(buckets["day"].items(), key=lambda x: x[1]["usage"], reverse=True))}
                prev_rank = {m: i for i, (m, _) in enumerate(sorted(buckets["prior_days"].items(), key=lambda x: x[1]["usage"], reverse=True))}

            for bk in ("day", "week", "month"):
                out = []
                for m, v in buckets[bk].items():
                    if v["usage"] <= 0 and v["reqs"] <= 0: continue
                    worth = calc_worth(v["usage"], v["tokens"], v["ptok"], v["ctok"])
                    delta = (prev_rank[m] - cur_rank[m]) if (m in cur_rank and m in prev_rank) else (999 if (m in cur_rank and prev_rank) else (-999 if (m in prev_rank and cur_rank) else 0))
                    out.append({"model": m, "usage": v["usage"], "reqs": v["reqs"], "tokens": v["tokens"], "worth": worth, "delta": delta})
                out.sort(key=lambda x: x["worth"], reverse=True)
                models[bk] = out
        except Exception as e:
            err = (err + " | " if err else "") + f"activity: {e}"

    ctrl = load_ctrl()
    eff_mode = ctrl.get("mode", "auto")
    cap = float(ctrl.get("daily_cap", 5.0) or 5.0)
    if eff_mode == "auto" and day >= cap: eff_mode = "codex-only"
    now = time.time()
    prune_jobs(now)
    jobs = enrich_jobs_with_logs([{**j, "elapsed": max(0, int(now - j.get("started_at", now)))} for j in ACTIVE_JOBS.values()])
    agent_stats, fail_reasons, bottlenecks = build_agent_diagnostics(load_runs(), jobs)
    return {
        "day": day, "week": week, "month": month, "rem": rem, "acct_credits": acct_credits,
        "models": models, "daily": daily_series, "hourly_today": get_hourly_today(),
        "day_date": day_target if MGMT else "", "has_mgmt": bool(MGMT), "er": err,
        "mode": ctrl.get("mode", "auto"), "effective_mode": eff_mode, "daily_cap": cap,
        "jobs": jobs, "recent_runs": load_runs()[::-1][:12],
        "agent_stats": agent_stats,
        "fail_reasons": fail_reasons,
        "bottlenecks": bottlenecks,
        "opencode_active": fetch_opencode_sessions()[0],
        "version": APP_VERSION,
        "opencode_sessions": fetch_opencode_sessions()[1],
        "roadmap": fetch_roadmap(jobs, fetch_opencode_sessions()[0], load_runs()),
    }

HTML = """<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>OpenMonitor</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'%3E%3Crect width='64' height='64' rx='14' fill='%23000'/%3E%3Crect x='14' y='36' width='8' height='14' rx='2' fill='%23fff'/%3E%3Crect x='28' y='24' width='8' height='26' rx='2' fill='%23fff'/%3E%3Crect x='42' y='14' width='8' height='36' rx='2' fill='%234ade80'/%3E%3C/svg%3E">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Geist:wght@400;500;600;700&display=swap" rel="stylesheet">
<style>
  *{box-sizing:border-box;margin:0;padding:0}
  html{scroll-behavior:smooth;scroll-snap-type:y proximity}
  html,body{background:#000;color:#fff;font-family:"Geist",ui-sans-serif,system-ui,sans-serif;-webkit-font-smoothing:antialiased}
  .section{min-height:100vh;scroll-snap-align:start;position:relative;display:flex;flex-direction:column;justify-content:center;padding:32px clamp(20px,4vw,64px)}
  .topbar{position:fixed;top:0;left:0;right:0;height:60px;display:flex;align-items:center;justify-content:space-between;padding:0 clamp(16px,3vw,32px);z-index:45;background:linear-gradient(to bottom,rgba(0,0,0,.92),rgba(0,0,0,0))}
  .brand{display:inline-flex;align-items:center;gap:8px;font-size:0.9rem;font-weight:600;letter-spacing:-.02em;color:#fafafa}
  .vnav{display:inline-flex;gap:4px;padding:4px;border-radius:9999px;background:#09090b}
  .vbtn{display:inline-flex;align-items:center;gap:7px;background:none;border:0;color:#71717a;font-family:"Geist",sans-serif;font-size:0.82rem;font-weight:500;padding:6px 14px;border-radius:9999px;cursor:pointer;transition:all .18s}
  .vbtn.active{background:#27272a;color:#fff}
  .live-dot{width:7px;height:7px;border-radius:50%;background:#4ade80;display:inline-block}
  .mode-ind{font-size:0.78rem;color:#71717a;display:inline-flex;align-items:center;gap:6px}
  .view-hidden{display:none!important}
  .tasks-wrap{min-height:100vh;padding:92px clamp(20px,4vw,64px) 96px;max-width:960px;margin:0 auto;display:flex;flex-direction:column;gap:36px}
  .task-sec-h{font-size:1.15rem;font-weight:600;letter-spacing:-.02em;color:#fafafa;margin-bottom:14px}
  .run-row{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:12px 16px;background:#050505;border-radius:10px;font-size:0.9rem;color:#d4d4d8;font-variant-numeric:tabular-nums}
  .run-row:hover{background:#09090b}
  .run-empty{color:#52525b;font-size:0.95rem;padding:24px 0}
  .hero-wrap{align-items:center;text-align:center}
  .tabs{position:relative;display:inline-flex;gap:4px;padding:4px;border-radius:9999px;background:#09090b;margin-bottom:28px}
  .pill{position:absolute;top:4px;left:4px;height:calc(100% - 8px);border-radius:9999px;background:#27272a;transition:transform .42s cubic-bezier(.34,1.56,.64,1),width .42s cubic-bezier(.34,1.56,.64,1);z-index:0}
  .tab{position:relative;z-index:1;background:none;border:0;color:#71717a;font-family:"Geist",sans-serif;font-size:0.85rem;font-weight:500;letter-spacing:.04em;padding:8px 18px;border-radius:9999px;cursor:pointer;transition:color .2s}
  .tab.active{color:#fff}
  .label{font-size:0.9rem;font-weight:500;letter-spacing:.04em;color:#71717a;margin-bottom:12px}
  .hero{font-size:clamp(4.2rem,15vw,8.5rem);font-weight:500;letter-spacing:-.055em;line-height:1;font-variant-numeric:tabular-nums;transition:color .3s ease;user-select:none}
  .ctrl-row{margin-top:26px;display:inline-flex;gap:6px;align-items:center}
  .cbtn{display:inline-flex;align-items:center;gap:7px;background:transparent;border:0;color:#71717a;font-family:"Geist",sans-serif;font-size:0.85rem;font-weight:500;padding:8px 14px;border-radius:8px;cursor:pointer;transition:background .18s ease,color .18s ease}
  .cbtn:hover{background:#09090b;color:#e4e4e7}
  .cbtn.active{background:#18181b;color:#fff}
  .cbtn.paused.active{background:#2a1215;color:#f87171}
  .cbtn.codex.active{background:#0f291a;color:#4ade80}
  .cbtn svg{width:15px;height:15px;stroke:currentColor;fill:none;stroke-width:2;stroke-linecap:round;stroke-linejoin:round}
  .toast{position:fixed;top:20px;left:50%;transform:translate(-50%,-16px);opacity:0;pointer-events:none;z-index:50;display:inline-flex;align-items:center;gap:10px;padding:10px 16px;border-radius:10px;background:#09090b;color:#fafafa;font-family:"Geist",sans-serif;font-size:0.875rem;font-weight:500;box-shadow:0 12px 32px rgba(0,0,0,.65);transition:opacity .22s ease,transform .22s ease}
  .toast.show{opacity:1;transform:translate(-50%,0)}
  .spin{width:14px;height:14px;border:2px solid #3f3f46;border-top-color:#fff;border-radius:50%;animation:sp .6s linear infinite}
  @keyframes sp{to{transform:rotate(360deg)}}
  .jobs{margin-top:22px;width:100%;max-width:560px;display:flex;flex-direction:column;gap:8px}
  .job{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:10px 16px;background:#09090b;border-radius:10px;font-size:0.9rem}
  .jmeta{text-align:left;color:#d4d4d8;font-variant-numeric:tabular-nums}
  .jstop{background:#7f1d1d;color:#fecaca;border:0;border-radius:6px;padding:6px 12px;font-family:"Geist",sans-serif;font-size:0.75rem;font-weight:600;cursor:pointer}
  .err{margin-top:14px;font-size:0.85rem;color:#f87171}
  .scroll-cue{position:absolute;bottom:24px;left:50%;transform:translateX(-50%);font-size:0.85rem;letter-spacing:.04em;color:#52525b;cursor:pointer;transition:color .2s}
  .scroll-cue:hover{color:#a1a1aa}

  .reveal{opacity:0;transform:translateY(28px);transition:opacity .48s ease,transform .48s ease;-webkit-mask-image:linear-gradient(to bottom,transparent 0%,#000 44px);mask-image:linear-gradient(to bottom,transparent 0%,#000 44px)}
  .reveal.visible{opacity:1;transform:translateY(0)}

  .chart-box{width:100%;position:relative}
  .chart-head{display:flex;justify-content:space-between;align-items:center;gap:16px;flex-wrap:wrap;margin-bottom:24px}
  .chart-sub{font-size:0.95rem;color:#71717a;margin-top:4px}
  .ctypes{display:inline-flex;gap:4px;padding:4px;border-radius:9999px;background:#09090b}
  .ctbtn{background:none;border:0;color:#71717a;font-family:"Geist",sans-serif;font-size:0.8rem;font-weight:500;padding:6px 14px;border-radius:9999px;cursor:pointer;transition:all .18s}
  .ctbtn.active{background:#27272a;color:#fff}
  .chart-svg{width:100%;height:340px;display:block;overflow:visible}
  .chart-pop{position:fixed;pointer-events:none;opacity:0;z-index:40;background:#09090b;color:#fafafa;padding:8px 12px;border-radius:8px;font-size:0.85rem;box-shadow:0 10px 28px rgba(0,0,0,.75);transition:opacity .12s ease;display:flex;align-items:center;gap:8px;font-variant-numeric:tabular-nums}
  .chart-pop.show{opacity:1}

  .table-stage{justify-content:flex-start;padding-top:64px;padding-bottom:96px}
  .toolbar{display:flex;justify-content:space-between;align-items:center;gap:12px;margin-bottom:20px;flex-wrap:wrap}
  .title-sm{font-size:1.75rem;font-weight:600;letter-spacing:-.03em;color:#fafafa}
  .search{background:#09090b;border:0;color:#fff;font-family:"Geist",sans-serif;font-size:1rem;padding:10px 14px;border-radius:8px;outline:none;width:280px}
  .sort-pills{display:inline-flex;gap:4px;padding:4px;border-radius:9999px;background:#09090b}
  .spbtn{background:none;border:0;color:#71717a;font-family:"Geist",sans-serif;font-size:0.8rem;font-weight:500;padding:6px 12px;border-radius:9999px;cursor:pointer;transition:all .18s}
  .spbtn.active{background:#27272a;color:#fff}
  .mlist{display:flex;flex-direction:column;gap:6px;width:100%}
  .mcard{background:#050505;border-radius:12px;transition:background .18s ease;overflow:hidden}
  .mcard:hover,.mcard.open{background:#09090b}
  .mhead{width:100%;display:flex;align-items:center;justify-content:space-between;gap:12px;padding:16px 18px;background:none;border:0;color:#fff;font-family:"Geist",sans-serif;font-size:clamp(0.95rem,1.4vw,1.2rem);font-weight:500;cursor:pointer;text-align:left}
  .mname{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;min-width:0}
  .mright{display:inline-flex;align-items:center;gap:12px;flex-shrink:0;font-size:0.9rem;font-variant-numeric:tabular-nums}
  .mchev{color:#52525b;transition:transform .24s cubic-bezier(.22,1,.36,1)}
  .mcard.open .mchev{transform:rotate(180deg);color:#a1a1aa}
  .mbody-wrap{display:grid;grid-template-rows:0fr;transition:grid-template-rows .28s cubic-bezier(.22,1,.36,1)}
  .mcard.open .mbody-wrap{grid-template-rows:1fr}
  .mbody{overflow:hidden}
  .mgrid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;padding:2px 18px 18px}
  .mstat-k{font-size:0.75rem;color:#71717a;margin-bottom:4px}
  .mstat-v{font-size:1.1rem;font-weight:600;color:#e4e4e7;font-variant-numeric:tabular-nums}
  .mfoot{margin-top:14px;padding:10px 18px;display:flex;justify-content:space-between;color:#71717a;font-size:0.9rem;font-variant-numeric:tabular-nums}
  @media (max-width: 640px){
    .table-stage{padding:36px 14px 72px}
    .search{width:100%}
    .mgrid{grid-template-columns:repeat(2,minmax(0,1fr))}
  }
  @media (prefers-reduced-motion:reduce){html{scroll-behavior:auto;scroll-snap-type:none}.pill,.reveal,.hero{transition:none}}

  .om-nav{display:flex;gap:20px;align-items:center;margin:0 0 22px 0;padding:0 0 12px 0}
  .om-nav button{background:none;border:none;color:#71717a;font:inherit;font-size:14px;cursor:pointer;padding:0;display:inline-flex;align-items:center;gap:8px;transition:color .15s}
  .om-nav button.active{color:#fafafa;font-weight:500}
  .om-dot{width:7px;height:7px;border-radius:999px;background:#4ade80;display:inline-block}
  .om-dot.pulse{animation:omPulse 1.4s ease-in-out infinite}
  @keyframes omPulse{0%,100%{opacity:.35}50%{opacity:1}}
  .t-sec{margin:0 0 28px 0}
  .t-h{font-size:13px;color:#71717a;margin:0 0 12px 0;font-weight:500}
  .t-row{padding:14px 0;display:flex;flex-direction:column;gap:8px}
  .t-top{display:flex;justify-content:space-between;align-items:baseline;gap:12px;flex-wrap:wrap}
  .t-title{font-size:14px;color:#fafafa;display:flex;align-items:baseline;gap:8px;flex-wrap:wrap}
  .t-meta{font-size:12px;color:#71717a;display:flex;align-items:center;gap:10px}
  .t-bar{height:3px;width:100%;background:#18181b;border-radius:999px;overflow:hidden;position:relative}
  .t-fill{height:100%;background:#fafafa;border-radius:999px;transition:width .35s ease}
  .t-fill.ok{background:#4ade80}
  .t-fill.warn{background:#fbbf24}
  .t-fill.bad{background:#f87171}
  .t-fill.ind{width:38%;position:absolute;animation:omSlide 1.6s ease-in-out infinite}
  @keyframes omSlide{0%{left:-38%}100%{left:100%}}
  .t-empty{font-size:13px;color:#52525b;padding:8px 0}

  .aj-card{background:#0a0a0c;border-radius:12px;padding:16px 18px;display:flex;flex-direction:column;gap:11px;margin-bottom:10px}
  .aj-top{display:flex;justify-content:space-between;align-items:center;gap:14px}
  .aj-left{display:flex;align-items:center;gap:10px;min-width:0;font-size:14px}
  .aj-issue{color:#fafafa;font-weight:500;flex-shrink:0}
  .aj-slug{color:#d4d4d8;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
  .aj-right{display:flex;align-items:center;gap:12px;flex-shrink:0;font-size:12.5px;color:#71717a;font-variant-numeric:tabular-nums}
  .aj-track{height:3px;width:100%;background:#18181b;border-radius:999px;overflow:hidden;position:relative}
  .aj-fill{height:100%;background:#4ade80;border-radius:999px;transition:width .4s ease}
  .aj-fill.warn{background:#fbbf24}
  .aj-fill.bad{background:#f87171}
  .aj-foot{display:flex;justify-content:space-between;align-items:center;font-size:12px;color:#71717a;font-variant-numeric:tabular-nums}
  .aj-step{color:#a1a1aa}
  .aj-btn{background:transparent;border:1px solid #27272a;color:#a1a1aa;font:inherit;font-size:12px;padding:4px 10px;border-radius:7px;cursor:pointer;transition:color .15s,border-color .15s,background .15s}
  .aj-btn:hover{color:#fafafa;border-color:#52525b;background:#18181b}
  .aj-btn.danger:hover{color:#fca5a5;border-color:#7f1d1d;background:rgba(127,29,29,.2)}

  .aj-stages{display:flex;gap:6px;flex-wrap:wrap}
  .aj-stg{font-size:11.5px;padding:3px 9px;border-radius:999px;background:#111113;color:#52525b;display:inline-flex;align-items:center;gap:5px}
  .aj-stg.done{color:#4ade80;background:rgba(74,222,128,.08)}
  .aj-stg.active{color:#fafafa;background:#18181b;font-weight:500}
  .aj-stg.active.stall{color:#fbbf24;background:rgba(251,191,36,.1)}
  .aj-log{color:#71717a;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:78%;font-size:12px}
  .aj-age{font-size:11.5px;color:#52525b;flex-shrink:0}
  .aj-age.stall{color:#fbbf24}

  .tl-wrap{position:relative;padding:8px 0 40px 0}
  .tl-spine{position:absolute;left:134px;top:0;bottom:0;width:2px;background:linear-gradient(to bottom,transparent 0%,#1f1f23 4%,#1f1f23 96%,transparent 100%);overflow:hidden}
  .tl-beam{position:absolute;left:0;top:0;width:100%;height:0%;background:linear-gradient(to bottom,#4ade80,#a1a1aa,transparent);transition:height .12s linear}
  .tl-item{display:flex;gap:36px;padding:0 0 40px 0;position:relative}
  .tl-left{width:118px;flex-shrink:0;position:sticky;top:88px;align-self:flex-start;text-align:right;padding-top:4px}
  .tl-title{font-size:15px;font-weight:500;color:#e4e4e7;line-height:1.2}
  .tl-sub{font-size:12px;color:#52525b;margin-top:4px;font-variant-numeric:tabular-nums}
  .tl-node{position:absolute;left:129px;top:8px;width:12px;height:12px;border-radius:999px;background:#0a0a0c;border:2px solid #3f3f46;z-index:2}
  .tl-node.live{border-color:#4ade80;background:#4ade80;box-shadow:0 0 12px rgba(74,222,128,.55)}
  .tl-node.done{border-color:#4ade80;background:#0a0a0c}
  .tl-right{flex:1;min-width:0;display:flex;flex-direction:column;gap:8px}
  @media (max-width:640px){
    .tl-spine{left:10px}
    .tl-node{left:5px}
    .tl-item{flex-direction:column;gap:10px;padding-left:28px}
    .tl-left{width:auto;position:static;text-align:left;padding-top:0}
  }

  /* om-mobile-nav */
  @media (max-width: 680px){
    body{
      padding-bottom: calc(96px + env(safe-area-inset-bottom, 0px)) !important;
      overflow-x: hidden;
    }
    header, .topbar, .top-bar{
      display: flex !important;
      justify-content: space-between !important;
      align-items: center !important;
      padding: 12px 16px !important;
      gap: 12px !important;
    }
    .vswitch, .view-switch, .view-tabs, .vtabs{
      position: fixed !important;
      left: 50% !important;
      bottom: calc(16px + env(safe-area-inset-bottom, 0px)) !important;
      transform: translateX(-50%) !important;
      z-index: 60 !important;
      background: rgba(18, 18, 20, 0.88) !important;
      -webkit-backdrop-filter: blur(20px) saturate(160%);
      backdrop-filter: blur(20px) saturate(160%);
      border: 1px solid rgba(255, 255, 255, 0.09) !important;
      border-radius: 999px !important;
      padding: 5px !important;
      gap: 2px !important;
      box-shadow: 0 12px 32px rgba(0, 0, 0, 0.65) !important;
      width: auto !important;
      max-width: calc(100vw - 28px) !important;
      white-space: nowrap !important;
    }
    .vswitch .vbtn, .view-switch .vbtn, .view-tabs .vbtn, .vtabs .vbtn{
      padding: 8px 16px !important;
      font-size: 13.5px !important;
      border-radius: 999px !important;
    }
    .aj-right{
      flex-wrap: nowrap;
      gap: 8px;
      font-size: 12px;
    }
  }

</style>  <link rel="icon" type="image/svg+xml" href="/icon.svg" />
  <link rel="apple-touch-icon" sizes="192x192" href="/apple-touch-icon.png" />
  <link rel="manifest" href="/manifest.webmanifest" />
  <meta name="theme-color" content="#000000" />
  <meta name="apple-mobile-web-app-capable" content="yes" />
  <meta name="apple-mobile-web-app-status-bar-style" content="black-translucent" />
  <meta name="apple-mobile-web-app-title" content="OpenMonitor" />
</head>
<body>
  <div id="toast" class="toast" role="status" aria-live="polite"></div>
  <div id="chart-pop" class="chart-pop"></div>
  <header class="topbar">
    <div class="brand">
      <svg width="20" height="20" viewBox="0 0 64 64"><rect width="64" height="64" rx="14" fill="#111"/><rect x="14" y="36" width="8" height="14" rx="2" fill="#fff"/><rect x="28" y="24" width="8" height="26" rx="2" fill="#fff"/><rect x="42" y="14" width="8" height="36" rx="2" fill="#4ade80"/></svg>
      <span>OpenMonitor</span>
    </div>
    <nav class="vnav" aria-label="View switch">
      <button class="vbtn active" data-view="spend">Spend</button>
      <button class="vbtn" data-view="tasks">Tasks <span id="task-badge" style="display:none"></span></button>
      <button class="vbtn" data-view="roadmap">Roadmap</button>
    </nav>
    <div class="mode-ind"><span id="mode-dot" class="live-dot" style="background:#52525b"></span><span id="mode-txt">auto</span></div>
  </header>
  <div id="view-spend">
  <section class="section hero-wrap">
    <div class="tabs" id="tabs">
      <div class="pill" id="pill"></div>
      <button class="tab active" data-key="day" data-label="OpenRouter Spend · Today">Today</button>
      <button class="tab" data-key="week" data-label="OpenRouter Spend · Week">Week</button>
      <button class="tab" data-key="month" data-label="OpenRouter Spend · 30D">Month</button>
      <button class="tab" data-key="rem" data-label="OpenRouter Account Credits">Left</button>
    </div>
    <h2 id="hero-label" class="label">OpenRouter Spend · Today</h2>
    <h1 id="ticker" class="hero">$0.0000</h1>
    <div class="ctrl-row" id="ctrl-row" role="group" aria-label="Mode toggle">
      <button class="cbtn" data-mode="auto"><svg viewBox="0 0 24 24"><path d="M13 2 3 14h9l-1 8 10-12h-9l1-8z"/></svg>Auto</button>
      <button class="cbtn codex" data-mode="codex-only"><svg viewBox="0 0 24 24"><polyline points="4 17 10 11 4 5"/><line x1="12" x2="20" y1="19" y2="19"/></svg>Codex Only</button>
      <button class="cbtn paused" data-mode="paused"><svg viewBox="0 0 24 24"><rect x="6" y="4" width="4" height="16"/><rect x="14" y="4" width="4" height="16"/></svg>Paused</button>
    </div>
    <div id="er" class="er"></div>
    <a class="scroll-cue" onclick="document.getElementById('chart-stage').scrollIntoView()">↓ Spend Trend</a>
  </section>

  <section id="chart-stage" class="section reveal">
    <div class="chart-box">
      <div class="chart-head">
        <div>
          <h2 id="chart-title" class="title-sm">Today's Spend Trend</h2>
          <div id="chart-sub" class="chart-sub">Hourly spend recorded today</div>
        </div>
        <div class="ctypes" id="ctypes">
          <button class="ctbtn active" data-type="line">Line</button>
          <button class="ctbtn" data-type="bar">Bar</button>
          <button class="ctbtn" data-type="pie">Pie</button>
        </div>
      </div>
      <svg id="chart" class="chart-svg"></svg>
    </div>
    <a class="scroll-cue" onclick="document.getElementById('table-stage').scrollIntoView()">↓ Model Breakdown</a>
  </section>

  <section id="table-stage" class="section table-stage reveal">
    <div class="toolbar">
      <h2 id="table-title" class="title-sm">Model Breakdown</h2>
      <div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap;width:auto">
        <div class="sort-pills" id="sort-pills">
          <button class="spbtn active" data-sort="worth">Worth</button>
          <button class="spbtn" data-sort="usage">Cost</button>
          <button class="spbtn" data-sort="reqs">Requests</button>
          <button class="spbtn" data-sort="delta">Move</button>
          <button class="spbtn" data-sort="model">Name</button>
        </div>
        <input id="filter" class="search" type="text" placeholder="Filter models..." />
      </div>
    </div>
    <div id="mlist" class="mlist"></div>
    <div id="mfoot" class="mfoot"></div>
  </section>

  </div>
  <main id="view-tasks" class="tasks-wrap view-hidden">
    <section>
      <h2 class="task-sec-h">Active Jobs</h2>
      <div id="jobs" style="display:flex;flex-direction:column;gap:10px"></div>
    </section>
        <section class="task-sec">
      <h2 class="task-sec-h">OpenCode Sessions</h2>
      <div id="oc-sessions-list" style="display:flex;flex-direction:column;gap:8px"></div>
    </section>
<section>
      <h2 class="task-sec-h">Recent Runs</h2>
      <div id="recent-runs" style="display:flex;flex-direction:column;gap:6px"></div>
    </section>
  </main>
  <main id="view-roadmap" class="tasks-wrap view-hidden">
    <section class="task-sec">
      <div style="display:flex;justify-content:space-between;align-items:baseline;margin-bottom:10px">
        <h2 class="task-sec-h" style="margin:0">Roadmap</h2>
        <span id="rm-pct" style="font-size:12.5px;color:#71717a;font-variant-numeric:tabular-nums"></span>
      </div>
      <div id="rm-summary" class="aj-card" style="gap:10px"></div>
    </section>
    <div id="rm-groups"></div>
  </main>
<script>
let data = {day:0, week:0, month:0, rem:null, acct_credits:null, models:{day:[],week:[],month:[]}, daily:[], hourly_today:[], jobs:[], mode:"auto", effective_mode:"auto", has_mgmt:false, err:""};
let activeKey = "day", chartType = "line", chartLocked = false, showKeyLeft = false, current = 0, sortKey = "worth", sortDir = -1, toastTimer = null;
const reduced = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
const PALETTE = ["#4ade80","#38bdf8","#fbbf24","#a78bfa","#fb7185","#34d399","#f472b6","#60a5fa"];

function movePill(btn){ const pill = document.getElementById("pill"); pill.style.width = btn.offsetWidth + "px"; pill.style.transform = `translateX(${btn.offsetLeft - 4}px)`; }
function colorFor(v, key){ if(key === "rem") return "#e4e4e7"; return v >= 10 ? "#f87171" : v >= 2 ? "#fbbf24" : "#4ade80"; }
function worthColor(w){ return w >= 70 ? "#4ade80" : w >= 40 ? "#fbbf24" : "#f87171"; }
function moveHtml(d){
  if(d === 999) return `<span style="color:#4ade80">New</span>`;
  if(d === -999) return `<span style="color:#52525b">Idle</span>`;
  if(d > 0) return `<span style="color:#4ade80">↑ ${d}</span>`;
  if(d < 0) return `<span style="color:#f87171">↓ ${Math.abs(d)}</span>`;
  return `<span style="color:#52525b">·</span>`;
}

function animateTo(target, key){
  const el = document.getElementById("ticker");
  el.style.color = colorFor(target, key);
  if(reduced){ el.textContent = "$" + target.toFixed(4); current = target; return; }
  const start = current, t0 = performance.now(), ms = 750;
  function step(now){
    const p = Math.min(1, (now - t0) / ms), ease = 1 - Math.pow(1 - p, 3);
    el.textContent = "$" + (start + (target - start) * ease).toFixed(4);
    if(p < 1) requestAnimationFrame(step); else current = target;
  }
  requestAnimationFrame(step);
}

function updateHero(){
  const btn = document.querySelector(".tab.active"), ticker = document.getElementById("ticker"), label = document.getElementById("hero-label");
  if(activeKey === "rem"){
    ticker.style.cursor = "pointer";
    const hasAcct = data.acct_credits !== null && data.acct_credits !== undefined;
    if(!showKeyLeft && hasAcct){ label.textContent = "OpenRouter Account Credits"; animateTo(data.acct_credits, "rem"); }
    else {
      label.textContent = "OpenRouter Key Cap Left";
      if(data.rem === null || data.rem === undefined){ ticker.style.color = "#e4e4e7"; ticker.textContent = "Unlimited"; current = 0; }
      else { animateTo(data.rem, "rem"); }
    }
  } else {
    ticker.style.cursor = "default"; label.textContent = btn.dataset.label; animateTo(data[activeKey] || 0, activeKey);
  }
}

function showToast(html){ const el = document.getElementById("toast"); el.innerHTML = html; el.classList.add("show"); clearTimeout(toastTimer); }
function hideToast(ms=2200){ clearTimeout(toastTimer); toastTimer = setTimeout(() => document.getElementById("toast").classList.remove("show"), ms); }
async function toastPromise(promise, msgs){
  showToast(`<span class="spin"></span><span>${msgs.loading}</span>`);
  try{
    const res = await promise;
    showToast(`<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="#4ade80" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><polyline points="20 6 9 17 4 12"/></svg><span>${msgs.success(res)}</span>`);
    hideToast(2200); return res;
  }catch(e){
    showToast(`<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="#f87171" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><path d="M18 6 6 18"/><path d="m6 6 12 12"/></svg><span>${msgs.error}</span>`);
    hideToast(3000); throw e;
  }
}
async function setMode(mode){
  const names = {"auto":"Auto", "codex-only":"Codex Only", "paused":"Paused"}, label = names[mode] || mode;
  await toastPromise(fetch("/control", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({mode})}).then(r => { if(!r.ok) throw new Error(); return r.json(); }),
    { loading: `Switching to ${label}…`, success: () => `Mode set to ${label}.`, error: `Could not switch to ${label}.` });
  switchPage(currentPage);
refresh();
}
async function stopJob(job_id){
  await toastPromise(fetch("/jobs/abort", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({job_id})}).then(r => { if(!r.ok) throw new Error(); return r.json(); }),
    { loading: `Stopping ${job_id}…`, success: () => `Stop signal sent.`, error: `Could not stop job.` });
  refresh();
}
async function dismissJob(job_id){
  await toastPromise(fetch("/jobs/dismiss", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({job_id})}).then(r => { if(!r.ok) throw new Error(); return r.json(); }),
    { loading: `Clearing ${job_id}…`, success: () => `Job dismissed.`, error: `Could not dismiss job.` });
  refresh();
}

function fmtElapsed(s){ return `${Math.floor(s/60)}m ${String(s%60).padStart(2,"0")}s`; }
function fmtTokens(n){ return n >= 1e6 ? (n/1e6).toFixed(2)+"M" : n >= 1e3 ? (n/1e3).toFixed(1)+"K" : String(n); }

let currentPage = (location.hash === "#tasks") ? "tasks" : "spend";
function switchPage(page){
  currentPage = (page === "tasks") ? "tasks" : "spend";
  location.hash = currentPage;
  const vs = document.getElementById("view-spend");
  const vt = document.getElementById("view-tasks");
  const ns = document.getElementById("nav-spend");
  const nt = document.getElementById("nav-tasks");
  if(vs) vs.style.display = currentPage === "spend" ? "" : "none";
  if(vt) vt.style.display = currentPage === "tasks" ? "" : "none";
  if(ns) ns.classList.toggle("active", currentPage === "spend");
  if(nt) nt.classList.toggle("active", currentPage === "tasks");
}
async function interruptOc(session_id){
  await toastPromise(fetch("/opencode/interrupt", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({session_id})}).then(r => r.json()).then(d => { if(!d.ok) throw new Error(); return d; }),
    { loading: "Interrupting session...", success: () => "Interrupt sent.", error: "Could not interrupt session." });
  refresh();
}
function escHtml(s){ return String(s || "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c])); }
function fmtTlDate(iso){
  if(!iso) return "Earlier";
  const d = new Date(iso);
  if(isNaN(d.getTime())) return "Earlier";
  return d.toLocaleDateString(undefined, { month: "short", day: "numeric" });
}
function updateTlBeam(){
  const wrap = document.getElementById("tl-wrap");
  const beam = document.getElementById("tl-beam");
  if(!wrap || !beam) return;
  const r = wrap.getBoundingClientRect();
  const vh = window.innerHeight || 800;
  const pct = Math.max(0, Math.min(100, ((vh * 0.55 - r.top) / Math.max(1, r.height)) * 100));
  beam.style.height = pct.toFixed(1) + "%";
}
window.addEventListener("scroll", updateTlBeam, { passive: true });
function renderRoadmap(){
  const D = (typeof data !== "undefined" ? data : null);
  const sumEl = document.getElementById("rm-summary");
  const grpEl = document.getElementById("rm-groups");
  const pctEl = document.getElementById("rm-pct");
  if(!D || !sumEl || !grpEl) return;
  const rm = D.roadmap || {};
  if(!rm.enabled){
    if(pctEl) pctEl.textContent = "";
    sumEl.innerHTML = `<div style="color:#52525b;font-size:13px">Configure FORGEJO_API_BASE, FORGEJO_REPO, and FORGEJO_TOKEN in ~/.config/openmonitor/env</div>`;
    grpEl.innerHTML = "";
    return;
  }
  const s = rm.summary || {};
  const total = Number(s.total || 0);
  const pct = Number(s.pct || 0);
  if(pctEl) pctEl.textContent = `${s.shipped || 0} / ${total} shipped · ${pct}%`;
  sumEl.innerHTML = `
    <div class="aj-track" style="height:4px"><div class="aj-fill" style="width:${pct}%"></div></div>
    <div style="display:flex;gap:16px;flex-wrap:wrap;font-size:12.5px;color:#71717a;font-variant-numeric:tabular-nums">
      <span><span style="color:#4ade80">●</span> ${s.in_progress || 0} active</span>
      <span><span style="color:#fbbf24">!</span> ${s.blocked || 0} blocked</span>
      <span><span style="color:#a1a1aa">○</span> ${s.planned || 0} upcoming</span>
      <span><span style="color:#52525b">✓</span> ${s.shipped || 0} closed</span>
    </div>`;

  const items = rm.items || [];
  const activeAndOpen = items.filter(x => x.status !== "shipped").sort((a, b) => {
    const rank = { in_progress: 0, blocked: 1, planned: 2 };
    return (rank[a.status] ?? 9) - (rank[b.status] ?? 9) || Number(b.id) - Number(a.id);
  });
  const shipped = items.filter(x => x.status === "shipped").sort((a, b) => {
    return String(b.updated_at || "").localeCompare(String(a.updated_at || "")) || Number(b.id) - Number(a.id);
  });

  const chapters = [];
  if(activeAndOpen.length){
    chapters.push({ title: "Now", sub: `${activeAndOpen.length} open`, node: activeAndOpen.some(x => x.status === "in_progress") ? "live" : "", list: activeAndOpen });
  }
  const byDate = new Map();
  for(const x of shipped){
    const lbl = fmtTlDate(x.updated_at);
    if(!byDate.has(lbl)) byDate.set(lbl, []);
    byDate.get(lbl).push(x);
  }
  for(const [lbl, list] of byDate.entries()){
    chapters.push({ title: lbl, sub: `${list.length} closed`, node: "done", list });
  }

  const rowHtml = (x) => {
    const icon = x.status === "in_progress"
      ? `<span class="om-dot pulse" style="background:#4ade80;flex-shrink:0"></span>`
      : x.status === "blocked"
        ? `<span style="color:#fbbf24;font-size:12px;flex-shrink:0">!</span>`
        : x.status === "shipped"
          ? `<span style="color:#4ade80;font-size:12px;flex-shrink:0">✓</span>`
          : `<span class="om-dot" style="background:#3f3f46;flex-shrink:0"></span>`;
    const right = x.status === "in_progress"
      ? `${escHtml(x.stage || "active")}${x.agent ? " · " + escHtml(x.agent) : ""}`
      : x.status === "shipped"
        ? `${x.sha ? escHtml(x.sha) : (x.agent ? escHtml(x.agent) : "closed")}${x.duration_sec ? " · " + fmtElapsed(x.duration_sec) : ""}`
        : (x.milestone ? escHtml(x.milestone) : "upcoming");
    const href = x.url ? `href="${escHtml(x.url)}" target="_blank" rel="noopener"` : "";
    const tag = x.url ? "a" : "div";
    return `<${tag} ${href} style="text-decoration:none;background:#0a0a0c;border-radius:10px;padding:11px 15px;display:flex;justify-content:space-between;align-items:center;gap:12px">
      <span style="display:flex;align-items:center;gap:10px;font-size:13.5px;color:${x.status==='shipped'?'#a1a1aa':'#e4e4e7'};min-width:0">
        ${icon}
        <span style="color:#71717a;flex-shrink:0">#${escHtml(x.id)}</span>
        <span style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:420px">${escHtml(x.title)}</span>
      </span>
      <span style="font-size:12px;color:${x.status==='in_progress'?'#4ade80':'#52525b'};flex-shrink:0;font-variant-numeric:tabular-nums">${right}</span>
    </${tag}>`;
  };

  grpEl.innerHTML = `<div id="tl-wrap" class="tl-wrap">
    <div class="tl-spine"><div id="tl-beam" class="tl-beam"></div></div>
    ${chapters.map(c => `
      <div class="tl-item">
        <div class="tl-left">
          <div class="tl-title">${escHtml(c.title)}</div>
          <div class="tl-sub">${escHtml(c.sub)}</div>
        </div>
        <span class="tl-node ${c.node}"></span>
        <div class="tl-right">${c.list.map(rowHtml).join("")}</div>
      </div>`).join("")}
  </div>`;
  requestAnimationFrame(updateTlBeam);
}


function cleanOcTitle(s){
  let t = String(s.title || s.id || "");
  if(s.issue_id){
    const re = new RegExp("^Issue\\s*#" + String(s.issue_id) + "\\s*[:-]?\\s*", "i");
    t = t.replace(re, "");
    return `#${escHtml(s.issue_id)} · ${escHtml(t || s.title)}`;
  }
  return escHtml(t);
}
function renderOpenCodeSection(){
  const D = (typeof data !== "undefined" ? data : null);
  if(!D) return;
  const jobs = D.jobs || [];
  const jobIssueIds = new Set(jobs.map(j => String(j.issue_id || "")).filter(Boolean));
  // Hide live OpenCode sessions that already have an Active Job card for the same issue_id
  const active = (D.opencode_active || []).filter(s => {
    const iid = String(s.issue_id || "");
    return !iid || !jobIssueIds.has(iid);
  });
  const recent = (D.opencode_sessions || []).filter(s => !s.active).slice(0, 5);

  const aj = document.getElementById("jobs");
  if(aj && active.length){
    const ocRows = active.map(s => {
      const dur = fmtElapsed(s.elapsed || 0);
      return `<div class="aj-card">
        <div class="aj-top">
          <div class="aj-left">
            <span class="om-dot pulse" style="background:#4ade80;flex-shrink:0"></span>
            <span class="aj-slug" style="color:#fafafa">${cleanOcTitle(s)}</span>
          </div>
          <div class="aj-right">
            <span>${escHtml(s.agent)} · ${dur} · $${Number(s.cost || 0).toFixed(4)}</span>
            <button class="aj-btn danger" onclick="interruptOc('${escHtml(s.id)}')">Stop</button>
          </div>
        </div>
        <div class="aj-track"><div class="t-fill ind ok"></div></div>
      </div>`;
    }).join("");
    if(jobs.length === 0){
      aj.innerHTML = ocRows;
    } else {
      aj.innerHTML += ocRows;
    }
  }

  // Keep Tasks pill badge deduplicated
  const badge = document.getElementById("task-badge");
  const totalLive = jobs.length + active.length;
  if(badge){
    if(totalLive > 0){
      badge.style.display = "inline-flex";
      badge.innerHTML = `<span class="om-dot pulse" style="width:6px;height:6px;margin:0 4px"></span>${totalLive}`;
    } else {
      badge.style.display = "none";
      badge.textContent = "";
    }
  }

  const el = document.getElementById("oc-sessions-list");
  if(!el) return;
  if(!recent.length){
    el.innerHTML = `<div style="color:#52525b;font-size:13px;padding:6px 2px">No recent OpenCode sessions</div>`;
    return;
  }
  el.innerHTML = recent.map(s => {
    const isFail = (s.outcome === "failed");
    const sym = isFail
      ? `<span style="color:#f87171;font-size:12px;flex-shrink:0">✕</span>`
      : `<span class="om-dot" style="background:#52525b;flex-shrink:0"></span>`;
    const dur = fmtElapsed(s.duration_sec || 0);
    return `<div style="background:#0a0a0c;border-radius:10px;padding:11px 16px">
      <div style="display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap">
        <div style="display:flex;align-items:center;gap:10px;font-size:13.5px;color:#a1a1aa;min-width:0">
          ${sym}
          <span style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:460px">${cleanOcTitle(s)}</span>
        </div>
        <div style="font-size:12.5px;color:#52525b;flex-shrink:0;font-variant-numeric:tabular-nums">
          ${escHtml(s.agent)} · ${dur} · $${Number(s.cost || 0).toFixed(4)}
        </div>
      </div>
    </div>`;
  }).join("");
}

function renderTasksView(){
  const D = (typeof data !== 'undefined' ? data : null);
  if(!D) return;
  const jobs = D.jobs || [];
  const ocActive = D.opencode_active || [];
  const ocRecent = D.opencode_sessions || [];
  const runs = (D.recent_runs || []).slice(0, 10);
  const liveCount = jobs.length + ocActive.length;
  const badge = document.getElementById("nav-tasks-badge");
  const cnt = document.getElementById("nav-tasks-count");
  if(badge && cnt){
    badge.style.display = liveCount > 0 ? "inline-flex" : "none";
    cnt.textContent = String(liveCount);
  }
  const ctrl = document.getElementById("tasks-ctrl");
  if(ctrl){
    const modes = ["auto", "codex-only", "paused"];
    const cur = D.mode || "auto";
    ctrl.innerHTML = `<div class="t-meta" style="gap:14px"><span>mode</span>` +
      modes.map(m => `<button onclick="setMode('${m}')" style="background:none;border:none;font:inherit;font-size:13px;cursor:pointer;padding:0;color:${cur===m?'#fafafa':'#52525b'}">${m}</button>`).join("") +
      `</div>`;
  }
  const lj = document.getElementById("tasks-live-jobs");
  if(lj){
    lj.innerHTML = jobs.length ? jobs.map(j => {
      const pct = Math.max(0, Math.min(100, Number(j.pct != null ? j.pct : 15)));
      const cls = j.abort ? "bad" : (j.stuck ? "warn" : (pct >= 100 ? "ok" : ""));
      const step = j.abort ? "stopping..." : (j.step || "running");
      const btn = j.abort
        ? `<button class="jstop" onclick="dismissJob('${j.job_id}')">dismiss</button>`
        : `<button class="jstop" onclick="stopJob('${j.job_id}')">stop</button>`;
      return `<div class="t-row">
        <div class="t-top">
          <div class="t-title"><span>#${escHtml(j.issue_id || "?")}</span><span style="color:#d4d4d8">${escHtml(j.slug || j.job_id)}</span></div>
          <div class="t-meta"><span>${escHtml(j.agent || "agent")}</span><span>${escHtml(step)}</span><span>${pct}%</span><span>${fmtElapsed(j.elapsed || 0)}</span>${btn}</div>
        </div>
        <div class="t-bar"><div class="t-fill ${cls}" style="width:${pct}%"></div></div>
      </div>`;
    }).join("") : `<div class="t-empty">no active build jobs</div>`;
  }
  const lo = document.getElementById("tasks-live-oc");
  if(lo){
    lo.innerHTML = ocActive.length ? ocActive.map(s => {
      const tag = s.issue_id ? `<span>#${escHtml(s.issue_id)}</span>` : "";
      return `<div class="t-row">
        <div class="t-top">
          <div class="t-title">${tag}<span style="color:#d4d4d8">${escHtml(s.title)}</span></div>
          <div class="t-meta"><span>${escHtml(s.agent)}</span><span>${fmtElapsed(s.elapsed || 0)}</span><span>$${Number(s.cost || 0).toFixed(4)}</span><button class="jstop" onclick="interruptOc('${escHtml(s.id)}')">stop</button></div>
        </div>
        <div class="t-bar"><div class="t-fill ind ok"></div></div>
      </div>`;
    }).join("") : `<div class="t-empty">no active opencode sessions</div>`;
  }
  const ro = document.getElementById("tasks-recent-oc");
  if(ro){
    const list = ocRecent.filter(s => !s.active).slice(0, 6);
    ro.innerHTML = list.length ? list.map(s => {
      const tag = s.issue_id ? `#${escHtml(s.issue_id)} ` : "";
      const col = s.outcome === "succeeded" ? "#4ade80" : (s.outcome === "failed" ? "#f87171" : "#71717a");
      return `<div class="t-row" style="padding:10px 0">
        <div class="t-top">
          <div class="t-title"><span class="om-dot" style="background:${col}"></span><span>${tag}${escHtml(s.title)}</span></div>
          <div class="t-meta"><span>${escHtml(s.agent)}</span><span>${fmtElapsed(s.duration_sec || 0)}</span><span>$${Number(s.cost || 0).toFixed(4)}</span></div>
        </div>
      </div>`;
    }).join("") : `<div class="t-empty">no recent opencode sessions</div>`;
  }
  const rr = document.getElementById("tasks-recent-runs");
  if(rr){
    rr.innerHTML = runs.length ? runs.map(r => {
      const ok = (r.rc === 0 || r.status === "shipped");
      const col = ok ? "#4ade80" : "#f87171";
      const rsn = r.reason || (ok ? "shipped" : `exit-${r.rc}`);
      return `<div class="t-row" style="padding:10px 0">
        <div class="t-top">
          <div class="t-title"><span class="om-dot" style="background:${col}"></span><span>#${escHtml(r.issue_id || "?")}</span><span style="color:#d4d4d8">${escHtml(r.slug || "")}</span></div>
          <div class="t-meta"><span>${escHtml(r.agent || "")}</span><span>${escHtml(rsn)}</span><span>${fmtElapsed(r.duration_sec || 0)}</span></div>
        </div>
      </div>`;
    }).join("") : `<div class="t-empty">no recent runs</div>`;
  }
}

const AJ_STAGES = [
  ["init", "Init"],
  ["coding", "Coding"],
  ["format", "Format"],
  ["qa", "QA"],
  ["visual_qa", "Visual QA"],
  ["merge", "Merge"],
];
function fmtAge(s){
  if(s == null) return "";
  if(s < 60) return `${s}s ago`;
  const m = Math.floor(s / 60);
  return s >= 180 ? `quiet ${m}m` : `${m}m ago`;
}
function renderActiveJobsCards(D){
  const el = document.getElementById("jobs");
  if(!el || !D) return;
  const jobs = D.jobs || [];
  if(!jobs.length){
    el.innerHTML = `<div style="color:#52525b;font-size:13px;padding:4px 2px">No active tasks — idle</div>`;
    return;
  }
  el.innerHTML = jobs.map(j => {
    const curStage = String(j.stage || "coding");
    const curIdx = Math.max(0, AJ_STAGES.findIndex(x => x[0] === curStage));
    const stalled = !!j.stalled && !j.abort;
    const dotCol = j.abort ? "#f87171" : (stalled ? "#fbbf24" : "#4ade80");
    const pills = AJ_STAGES.map(([id, label], i) => {
      const cls = i < curIdx ? "done" : (i === curIdx ? (stalled ? "active stall" : "active") : "");
      const mark = i < curIdx ? "✓ " : (i === curIdx ? "● " : "");
      const att = (id === "coding" && i === curIdx && j.attempt > 1) ? ` ${j.attempt}/3` : "";
      return `<span class="aj-stg ${cls}">${mark}${label}${att}</span>`;
    }).join("");
    const btn = j.abort
      ? `<button class="aj-btn" onclick="dismissJob('${escHtml(j.job_id)}')">Dismiss</button>`
      : (j.auto ? `` : `<button class="aj-btn danger" onclick="stopJob('${escHtml(j.job_id)}')">Stop</button>`);
    const lastLine = j.last_line ? escHtml(j.last_line) : (j.abort ? "Stopping..." : "Running...");
    const ageTxt = j.log_age_sec != null ? fmtAge(j.log_age_sec) : "";
    return `<div class="aj-card">
      <div class="aj-top">
        <div class="aj-left">
          <span class="om-dot${j.abort ? "" : " pulse"}" style="background:${dotCol};flex-shrink:0"></span>
          <span class="aj-issue">#${escHtml(j.issue_id || "?")}</span>
          <span class="aj-slug">${escHtml(j.slug || j.job_id)}</span>
        </div>
        <div class="aj-right">
          <span>${escHtml(j.agent || "agent")} · ${fmtElapsed(j.elapsed || 0)}</span>
          ${btn}
        </div>
      </div>
      <div class="aj-stages">${pills}</div>
      <div class="aj-foot">
        <span class="aj-log">${lastLine}</span>
        <span class="aj-age${stalled ? " stall" : ""}">${ageTxt}</span>
      </div>
    </div>`;
  }).join("");
}

function renderJobsAndCtrl(){
  document.querySelectorAll(".cbtn").forEach(b => b.classList.toggle("active", b.dataset.mode === data.effective_mode));
  const m = data.effective_mode || "auto";
  document.getElementById("mode-txt").textContent = m;
  document.getElementById("mode-dot").style.background = m === "paused" ? "#f87171" : m === "codex-only" ? "#fbbf24" : "#4ade80";
  const jobs = data.jobs || [];
  const badge = document.getElementById("task-badge");
  if(jobs.length){ badge.style.display = "inline-flex"; badge.style.alignItems = "center"; badge.style.gap = "5px"; badge.innerHTML = `<span class="live-dot"></span>${jobs.length}`; }
  else { badge.style.display = "none"; }
  const jEl = document.getElementById("jobs");
  jEl.innerHTML = jobs.length ? jobs.map(j => `
    <div class="job">
      <div class="jtop">
        <div class="jmeta">#${j.issue_id} · ${j.slug} · <b>${j.agent}</b> · ${fmtElapsed(j.elapsed)}</div>
        <button class="jstop" onclick="${j.abort ? `dismissJob('${j.job_id}')` : `stopJob('${j.job_id}')`}">${j.abort ? "Dismiss" : "Stop"}</button>
      </div>
      <div class="jbar-bg"><div class="jbar-fg" style="width:${j.pct||10}%;background:${j.stuck?"#f87171":"#4ade80"}"></div></div>
      <div class="jstep">${j.step||"Working"} · ${j.pct||10}%</div>
    </div>`).join("") : `<div class="run-empty">No active tasks — idle</div>`;
  const rr = document.getElementById("recent-runs");
  const runs = data.recent_runs || [];
  rr.innerHTML = runs.length ? runs.map(r => {
    const ok = r.rc === 0 || r.status === "shipped";
    const dur = Number(r.duration_sec || 0);
    return `<div class="run-row">
      <div style="display:flex;align-items:center;gap:10px;min-width:0;overflow:hidden">
        <span style="color:${ok?"#4ade80":"#f87171"};font-weight:700">${ok?"✓":"✕"}</span>
        <span style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis">#${r.issue_id||"?"} · ${r.slug||""}</span>
      </div>
      <div style="color:#71717a;flex-shrink:0">${r.agent||"?"} · ${fmtElapsed(dur)}</div>
    </div>`;
  }).join("") : `<div class="run-empty">No recent runs yet</div>`;

  renderTasksView();
  renderOpenCodeSection();

  renderActiveJobsCards(data);
  renderOpenCodeSection();
  renderRoadmap();
}

function buildCalendarDays(daysCount, byDate){
  const out = [], now = new Date();
  const base = Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate());
  for(let i = daysCount - 1; i >= 0; i--){
    const d = new Date(base - i * 86400000).toISOString().slice(0, 10);
    out.push({label: d.slice(5), full: d, usage: byDate[d] || 0});
  }
  return out;
}

function renderChart(){
  const svg = document.getElementById("chart");
  document.querySelectorAll(".ctbtn").forEach(b => b.classList.toggle("active", b.dataset.type === chartType));
  const w = Math.max(320, svg.clientWidth || 900), h = 340;
  svg.setAttribute("viewBox", `0 0 ${w} ${h}`);

  if(chartType === "pie"){
    const bk = activeKey === "rem" ? "month" : activeKey;
    const rows = ((data.models && data.models[bk]) || []).filter(r => r.usage > 0);
    const total = rows.reduce((s,r)=>s+r.usage, 0);
    document.getElementById("chart-title").textContent = "Model Cost Share";
    document.getElementById("chart-sub").textContent = total > 0 ? `$${total.toFixed(4)} across ${rows.length} models` : "No model spend in this window";
    if(!total){ svg.innerHTML = ""; return; }
    const top = rows.slice(0, 7);
    const other = rows.slice(7).reduce((s,r)=>s+r.usage, 0);
    if(other > 0) top.push({model:"Other", usage:other});
    const cx = w < 640 ? w / 2 : w * 0.35, cy = h / 2, R = Math.min(cx - 20, cy - 16, 132), rIn = R * 0.56;
    let ang = -Math.PI / 2, paths = "";
    top.forEach((m, i) => {
      const frac = m.usage / total, a2 = ang + frac * Math.PI * 2, c = PALETTE[i % PALETTE.length];
      if(frac >= 0.999){
        paths += `<circle cx="${cx}" cy="${cy}" r="${R}" fill="${c}" opacity="0.9" onmouseenter="showPop(event,'${m.model}',${m.usage},'${c}','${(frac*100).toFixed(1)}%')" onmousemove="movePop(event)" onmouseleave="hidePop()"/>
                  <circle cx="${cx}" cy="${cy}" r="${rIn}" fill="#000"/>`;
      } else {
        const x1=cx+R*Math.cos(ang), y1=cy+R*Math.sin(ang), x2=cx+R*Math.cos(a2), y2=cy+R*Math.sin(a2);
        const ix1=cx+rIn*Math.cos(a2), iy1=cy+rIn*Math.sin(a2), ix2=cx+rIn*Math.cos(ang), iy2=cy+rIn*Math.sin(ang);
        const lg = frac > 0.5 ? 1 : 0;
        const d = `M ${x1.toFixed(1)} ${y1.toFixed(1)} A ${R} ${R} 0 ${lg} 1 ${x2.toFixed(1)} ${y2.toFixed(1)} L ${ix1.toFixed(1)} ${iy1.toFixed(1)} A ${rIn} ${rIn} 0 ${lg} 0 ${ix2.toFixed(1)} ${iy2.toFixed(1)} Z`;
        paths += `<path d="${d}" fill="${c}" opacity="0.9" style="cursor:pointer;transition:opacity .15s" onmouseenter="showPop(event,'${m.model}',${m.usage},'${c}','${(frac*100).toFixed(1)}%');this.style.opacity=1" onmousemove="movePop(event)" onmouseleave="hidePop();this.style.opacity=0.9"/>`;
      }
      ang = a2;
    });
    const legend = w >= 640 ? top.map((m, i) => {
      const lx = w * 0.58, ly = 44 + i * 32, c = PALETTE[i % PALETTE.length];
      return `<circle cx="${lx}" cy="${ly}" r="5" fill="${c}"/><text x="${lx+14}" y="${ly+4}" fill="#d4d4d8" font-size="13" font-family="Geist,sans-serif">${m.model}</text>
              <text x="${w-8}" y="${ly+4}" text-anchor="end" fill="#71717a" font-size="13" font-family="Geist,sans-serif">$${m.usage.toFixed(4)}</text>`;
    }).join("") : "";
    svg.innerHTML = paths + legend;
    return;
  }

  const byDate = {}; (data.daily || []).forEach(p => { byDate[p.date] = p.usage; });
  let pts = [];
  if(activeKey === "day"){
    pts = (data.hourly_today || []).map(p => ({label: p.label, full: `Today ${p.label}`, usage: p.usage}));
    document.getElementById("chart-title").textContent = "Today's Spend Trend";
    document.getElementById("chart-sub").textContent = "Hourly spend recorded by servlenovo1";
  } else if(activeKey === "week"){
    pts = buildCalendarDays(7, byDate);
    document.getElementById("chart-title").textContent = "7-Day Spend Trend";
    document.getElementById("chart-sub").textContent = "Last 7 UTC days";
  } else {
    pts = buildCalendarDays(30, byDate);
    document.getElementById("chart-title").textContent = "30-Day Spend Trend";
    document.getElementById("chart-sub").textContent = "Last 30 UTC days";
  }
  if(!pts.length){ svg.innerHTML = ""; return; }

  const padL = 58, padB = 34, padT = 14, plotW = w - padL - 12, plotH = h - padB - padT;
  const maxU = Math.max(0.005, ...pts.map(p => p.usage));
  const grid = [0.25, 0.5, 0.75, 1].map(f => {
    const gy = padT + plotH * (1 - f);
    return `<line x1="${padL}" y1="${gy.toFixed(1)}" x2="${w}" y2="${gy.toFixed(1)}" stroke="#18181b" stroke-dasharray="4 4"/>
            <text x="0" y="${(gy + 4).toFixed(1)}" fill="#52525b" font-size="12" font-family="Geist,sans-serif">$${(maxU * f).toFixed(maxU < 0.1 ? 3 : 2)}</text>`;
  }).join("");

  if(chartType === "line"){
    const step = pts.length > 1 ? plotW / (pts.length - 1) : plotW / 2;
    const coords = pts.map((p, i) => ({
      x: pts.length > 1 ? padL + i * step : padL + plotW / 2,
      y: padT + plotH * (1 - p.usage / maxU),
      ...p
    }));
    const lineD = coords.map((c, i) => `${i===0?"M":"L"} ${c.x.toFixed(1)} ${c.y.toFixed(1)}`).join(" ");
    const areaD = `${lineD} L ${coords[coords.length-1].x.toFixed(1)} ${(padT+plotH).toFixed(1)} L ${coords[0].x.toFixed(1)} ${(padT+plotH).toFixed(1)} Z`;
    const dots = coords.map((c, i) => {
      const showLbl = pts.length <= 10 || i % Math.ceil(pts.length / 8) === 0 || i === pts.length - 1;
      const lbl = showLbl ? `<text x="${c.x.toFixed(1)}" y="${h - 8}" text-anchor="middle" fill="#71717a" font-size="12" font-family="Geist,sans-serif">${c.label}</text>` : "";
      const col = colorFor(c.usage, "day");
      return `${lbl}<circle cx="${c.x.toFixed(1)}" cy="${c.y.toFixed(1)}" r="4" fill="${col}" opacity="${c.usage>0?0.95:0.3}" style="cursor:pointer"
        onmouseenter="showPop(event,'${c.full}',${c.usage},'${col}');this.setAttribute('r',7)" onmousemove="movePop(event)" onmouseleave="hidePop();this.setAttribute('r',4)"/>`;
    }).join("");
    svg.innerHTML = `<defs><linearGradient id="ag" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#4ade80" stop-opacity="0.28"/><stop offset="100%" stop-color="#4ade80" stop-opacity="0"/></linearGradient></defs>
      ${grid}<path d="${areaD}" fill="url(#ag)"/><path d="${lineD}" fill="none" stroke="#4ade80" stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round"/>${dots}`;
    return;
  }

  const bw = plotW / pts.length;
  const bars = pts.map((p, i) => {
    const bh = p.usage > 0 ? Math.max(6, (p.usage / maxU) * plotH) : 2;
    const rw = Math.max(6, Math.min(72, bw * 0.68));
    const x = (padL + i * bw + (bw - rw) / 2).toFixed(1), y = (padT + plotH - bh).toFixed(1);
    const c = p.usage > 0 ? colorFor(p.usage, "day") : "#18181b";
    const showLbl = pts.length <= 10 || i % Math.ceil(pts.length / 8) === 0 || i === pts.length - 1;
    const lbl = showLbl ? `<text x="${(padL + i * bw + bw / 2).toFixed(1)}" y="${h - 8}" text-anchor="middle" fill="#71717a" font-size="12" font-family="Geist,sans-serif">${p.label}</text>` : "";
    return `<rect x="${x}" y="${y}" width="${rw.toFixed(1)}" height="${bh.toFixed(1)}" rx="6" fill="${c}" opacity="0.9" style="cursor:pointer;transition:opacity .15s"
      onmouseenter="showPop(event,'${p.full}',${p.usage},'${c}');this.style.opacity=1" onmousemove="movePop(event)" onmouseleave="hidePop();this.style.opacity=0.9"/>${lbl}`;
  }).join("");
  svg.innerHTML = grid + bars;
}

function showPop(e, dt, u, c, extra=""){
  const pop = document.getElementById("chart-pop");
  pop.innerHTML = `<span style="width:8px;height:8px;border-radius:50%;background:${c};display:inline-block"></span><span style="color:#a1a1aa">${dt}</span><span style="font-weight:600">$${u.toFixed(4)}</span>${extra?`<span style="color:#71717a">(${extra})</span>`:""}`;
  pop.classList.add("show"); movePop(e);
}
function movePop(e){
  const pop = document.getElementById("chart-pop");
  pop.style.left = Math.min(window.innerWidth - 240, e.clientX + 12) + "px";
  pop.style.top = (e.clientY - 44) + "px";
}
function hidePop(){ document.getElementById("chart-pop").classList.remove("show"); }

let openModels = new Set();
function toggleModel(m){
  if(openModels.has(m)) openModels.delete(m); else openModels.add(m);
  renderTable();
}

function renderTable(){
  const bk = activeKey === "rem" ? "month" : activeKey;
  const dayTitle = data.day_date ? `Latest Model Breakdown (${data.day_date} UTC)` : "Latest Model Breakdown";
  const titles = {day: dayTitle, week:"7-Day Model Breakdown", month:"30-Day Model Breakdown"};
  document.getElementById("table-title").textContent = titles[bk] || "Model Breakdown";
  document.querySelectorAll(".spbtn").forEach(b => b.classList.toggle("active", b.dataset.sort === sortKey));

  const q = document.getElementById("filter").value.trim().toLowerCase();
  const list = (data.models && data.models[bk]) || [];
  const rows = list.filter(r => !q || r.model.toLowerCase().includes(q))
    .sort((a,b) => { const av = a[sortKey], bv = b[sortKey]; return typeof av === "string" ? av.localeCompare(bv)*sortDir : (av-bv)*sortDir; });

  const mlist = document.getElementById("mlist"), mfoot = document.getElementById("mfoot");
  if(!rows.length){
    mlist.innerHTML = `<div style="color:#52525b;text-align:center;padding:28px">${data.has_mgmt ? "No matching models" : "Add OPENROUTER_MGMT_KEY for model breakdown"}</div>`;
    mfoot.innerHTML = ""; return;
  }
  mlist.innerHTML = rows.map(r => {
    const isOpen = openModels.has(r.model);
    const safe = r.model.replace(/'/g, "\\'");
    return `<div class="mcard ${isOpen ? "open" : ""}">
      <button class="mhead" onclick="toggleModel('${safe}')">
        <span class="mname">${r.model}</span>
        <span class="mright">
          ${sortKey==="worth" ? `<span style="color:${worthColor(r.worth)}">${r.worth.toFixed(1)}</span>` : sortKey==="usage" ? `<span style="color:${colorFor(r.usage,"day")}">$${r.usage.toFixed(4)}</span>` : sortKey==="reqs" ? `<span style="color:#a1a1aa">${r.reqs.toLocaleString()}</span>` : sortKey==="delta" ? `<span>${moveHtml(r.delta)}</span>` : ""}
          <svg class="mchev" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="6 9 12 15 18 9"/></svg>
        </span>
      </button>
      <div class="mbody-wrap"><div class="mbody">
        <div class="mgrid">
          <div><div class="mstat-k">Worth</div><div class="mstat-v" style="color:${worthColor(r.worth)}">${r.worth.toFixed(1)}</div></div>
          <div><div class="mstat-k">Cost</div><div class="mstat-v" style="color:${colorFor(r.usage,"day")}">$${r.usage.toFixed(4)}</div></div>
          <div><div class="mstat-k">Requests</div><div class="mstat-v">${r.reqs.toLocaleString()}</div></div>
          <div><div class="mstat-k">Tokens</div><div class="mstat-v">${fmtTokens(r.tokens)}</div></div>
        </div>
      </div></div>
    </div>`;
  }).join("");
  const totUsd = rows.reduce((s,r)=>s+r.usage,0);
  mfoot.innerHTML = `<span>${rows.length} models</span><span style="color:${colorFor(totUsd,"day")}">Total $${totUsd.toFixed(4)}</span>`;
}

document.querySelectorAll(".tab").forEach(btn => btn.addEventListener("click", () => {
  document.querySelectorAll(".tab").forEach(b => b.classList.remove("active"));
  btn.classList.add("active"); movePill(btn); activeKey = btn.dataset.key;
  if(!chartLocked) chartType = activeKey === "day" ? "line" : "bar";
  updateHero(); renderChart(); renderTable();
}));
document.querySelectorAll(".ctbtn").forEach(btn => btn.addEventListener("click", () => {
  chartType = btn.dataset.type; chartLocked = true; renderChart();
}));
document.querySelectorAll(".cbtn").forEach(btn => btn.addEventListener("click", () => setMode(btn.dataset.mode)));
document.getElementById("ticker").addEventListener("click", () => { if(activeKey === "rem"){ showKeyLeft = !showKeyLeft; updateHero(); } });
document.querySelectorAll(".spbtn").forEach(btn => btn.addEventListener("click", () => {
  const k = btn.dataset.sort; sortDir = (sortKey === k) ? -sortDir : (k === "model" ? 1 : -1); sortKey = k; renderTable();
}));
document.getElementById("filter").addEventListener("input", renderTable);
window.addEventListener("keydown", e => { if(e.key === "Escape" && openModels.size){ openModels.clear(); renderTable(); } });

const obs = new IntersectionObserver(entries => {
  entries.forEach(en => en.target.classList.toggle("visible", en.isIntersecting));
}, {threshold: 0.18});
document.querySelectorAll(".reveal").forEach(el => obs.observe(el));
window.addEventListener("resize", () => { movePill(document.querySelector(".tab.active")); renderChart(); });

async function refresh(){
  try{
    const r = await fetch("/api", {cache:"no-store"});
    data = await r.json();
    updateHero(); renderJobsAndCtrl(); renderChart(); renderTable();
    document.getElementById("er").textContent = data.err || "";
  }catch(e){ document.getElementById("er").textContent = e.message; }
}

document.querySelectorAll(".vbtn").forEach(btn => btn.addEventListener("click", () => {
  const v = btn.dataset.view;
  document.querySelectorAll(".vbtn").forEach(b => b.classList.toggle("active", b === btn));
  document.getElementById("view-spend").classList.toggle("view-hidden", v !== "spend");
  document.getElementById("view-tasks").classList.toggle("view-hidden", v !== "tasks");
  document.getElementById("view-roadmap").classList.toggle("view-hidden", v !== "roadmap");
  if(v === "spend"){ movePill(document.querySelector(".tab.active")); renderChart(); }
  window.scrollTo({top: 0, behavior: "instant"});
}));
movePill(document.querySelector(".tab.active")); refresh();
setInterval(refresh, 5000);

/* om-swipe-init */
(function(){
  const VIEWS = ["spend", "tasks", "roadmap"];
  // Tag the pill container around .vbtn dynamically so desktop & mobile match regardless of class name
  const firstBtn = document.querySelector(".vbtn[data-view]");
  if(firstBtn && firstBtn.parentElement){
    firstBtn.parentElement.classList.add("vswitch");
  }
  function getActiveView(){
    const act = document.querySelector(".vbtn.active[data-view]");
    return act ? act.getAttribute("data-view") : "spend";
  }
  function goView(v){
    const btn = document.querySelector(`.vbtn[data-view="${v}"]`);
    if(btn){
      btn.click();
      window.scrollTo({ top: 0, behavior: "smooth" });
    }
  }
  let sx = 0, sy = 0, st = 0, tracking = false;
  document.addEventListener("touchstart", (e) => {
    if(e.touches.length !== 1) { tracking = false; return; }
    const tgt = e.target;
    if(tgt && tgt.closest && tgt.closest("button, a, input, select, textarea, svg, .chart-wrap, [data-no-swipe]")){
      tracking = false;
      return;
    }
    sx = e.touches[0].clientX;
    sy = e.touches[0].clientY;
    st = Date.now();
    tracking = true;
  }, { passive: true });
  document.addEventListener("touchend", (e) => {
    if(!tracking || !e.changedTouches.length) return;
    tracking = false;
    const dx = e.changedTouches[0].clientX - sx;
    const dy = e.changedTouches[0].clientY - sy;
    const dt = Date.now() - st;
    if(dt > 600 || Math.abs(dx) < 55 || Math.abs(dx) < Math.abs(dy) * 1.4) return;
    const idx = VIEWS.indexOf(getActiveView());
    if(idx === -1) return;
    if(dx < 0 && idx < VIEWS.length - 1) goView(VIEWS[idx + 1]);
    else if(dx > 0 && idx > 0) goView(VIEWS[idx - 1]);
  }, { passive: true });
})();


/* om-pwa-updater */
(function(){
  let swReg = null;
  let reloading = false;
  if("serviceWorker" in navigator){
    navigator.serviceWorker.register("/sw.js").then(reg => {
      swReg = reg;
      reg.update().catch(() => {});
    }).catch(() => {});
  }
  async function checkVersion(){
    if(reloading) return;
    try{
      const r = await fetch("/api", { cache: "no-store" });
      if(!r.ok) return;
      const d = await r.json();
      const v = d && d.version;
      if(!v) return;
      if(!window.__OM_VERSION){
        window.__OM_VERSION = v;
        return;
      }
      if(window.__OM_VERSION !== v){
        reloading = true;
        try { if(swReg) await swReg.update(); } catch(_){}
        try {
          if("caches" in window){
            const keys = await caches.keys();
            await Promise.all(keys.map(k => caches.delete(k)));
          }
        } catch(_){}
        location.reload();
      }
    }catch(_){}
  }
  document.addEventListener("visibilitychange", () => {
    if(document.visibilityState === "visible"){
      if(swReg) swReg.update().catch(() => {});
      checkVersion();
    }
  });
  setInterval(checkVersion, 30000);
  checkVersion();
})();

</script></body></html>""".encode()

class H(BaseHTTPRequestHandler):
    def read_body(self):
        n = int(self.headers.get("Content-Length", "0") or 0)
        return json.loads(self.rfile.read(n)) if n else {}
    def send_json(self, obj, code=200):
        b = json.dumps(obj).encode()
        self.send_response(code); self.send_header("Content-Type", "application/json"); self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        if self.path.split("?")[0] == "/icon.svg":
            self.send_response(200); self.send_header("Content-Type", "image/svg+xml"); self.send_header("Cache-Control", "public, max-age=86400"); self.end_headers(); self.wfile.write(ICON_SVG); return
        if self.path.split("?")[0] in ("/icon-192.png", "/apple-touch-icon.png", "/apple-touch-icon-precomposed.png"):
            self.send_response(200); self.send_header("Content-Type", "image/png"); self.send_header("Cache-Control", "public, max-age=86400"); self.end_headers(); self.wfile.write(ICON_192_PNG); return
        if self.path.split("?")[0] == "/icon-512.png":
            self.send_response(200); self.send_header("Content-Type", "image/png"); self.send_header("Cache-Control", "public, max-age=86400"); self.end_headers(); self.wfile.write(ICON_512_PNG); return
        if self.path.split("?")[0] == "/manifest.webmanifest":
            self.send_response(200); self.send_header("Content-Type", "application/manifest+json"); self.send_header("Cache-Control", "no-cache"); self.end_headers(); self.wfile.write(MANIFEST_JSON); return
        if self.path.split("?")[0] == "/sw.js":
            self.send_response(200); self.send_header("Content-Type", "application/javascript"); self.send_header("Cache-Control", "no-store"); self.end_headers(); self.wfile.write(SW_JS); return
        if self.path.startswith("/api"): self.send_json(fetch_spend())
        elif self.path.startswith("/control"):
            d = fetch_spend()
            self.send_json({"mode": d["effective_mode"], "raw_mode": d["mode"], "day": d["day"], "daily_cap": d["daily_cap"]})
        elif self.path.startswith("/jobs/status"):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            jid = qs.get("id", [""])[0]
            j = ACTIVE_JOBS.get(jid, {})
            self.send_json({"abort": bool(j.get("abort")) or load_ctrl().get("mode") == "paused"})
        else:
            self.send_response(200); self.send_header("Content-Type", "text/html; charset=utf-8"); self.end_headers(); self.wfile.write(HTML)
    def do_POST(self):
        b = self.read_body()
        if self.path == "/control":
            c = load_ctrl()
            if b.get("mode") in ("auto", "codex-only", "paused"): c["mode"] = b["mode"]
            if "daily_cap" in b: c["daily_cap"] = float(b["daily_cap"])
            save_ctrl(c); self.send_json(c)
        elif self.path == "/jobs/start":
            jid = str(b.get("job_id", ""))
            _iid = str(b.get("issue_id", ""))
            if _iid:
                for _old_jid in [k for k, v in list(ACTIVE_JOBS.items()) if str(v.get("issue_id", "")) == _iid and k != jid]:
                    ACTIVE_JOBS.pop(_old_jid, None)
            ACTIVE_JOBS[jid] = {**b, "started_at": time.time(), "abort": False}
            save_active_jobs()
            self.send_json({"ok": True})
        elif self.path == "/jobs/abort":
            jid = str(b.get("job_id", ""))
            if jid in ACTIVE_JOBS:
                ACTIVE_JOBS[jid]["abort"] = True
                ACTIVE_JOBS[jid]["aborted_at"] = time.time()
            save_active_jobs()
            self.send_json({"ok": True})
        elif self.path == "/jobs/stage":
            jid = str(b.get("job_id", ""))
            if jid in ACTIVE_JOBS:
                ACTIVE_JOBS[jid]["stage"] = str(b.get("stage", "coding"))
                ACTIVE_JOBS[jid]["attempt"] = int(b.get("attempt", 1) or 1)
                if b.get("label"):
                    ACTIVE_JOBS[jid]["step"] = str(b.get("label"))
                save_active_jobs()
            self.send_json({"ok": True})
        elif self.path == "/jobs/step":
            jid = str(b.get("job_id", ""))
            if jid in ACTIVE_JOBS:
                if "step" in b:
                    ACTIVE_JOBS[jid]["step"] = str(b.get("step", ""))
                if "pct" in b:
                    try:
                        ACTIVE_JOBS[jid]["pct"] = max(0, min(100, int(float(b.get("pct", 0)))))
                    except Exception:
                        pass
            save_active_jobs()
            self.send_json({"ok": True})
        elif self.path == "/opencode/interrupt":
            sid = str(b.get("session_id", ""))
            ok = False
            if sid and re.match(r"^[A-Za-z0-9_-]+$", sid):
                try:
                    import subprocess
                    oc_bin = str(Path.home() / ".local/bin/opencode")
                    if not Path(oc_bin).exists():
                        oc_bin = "opencode"
                    subprocess.run([oc_bin, "api", "POST", f"/api/session/{sid}/interrupt"], timeout=5, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    ok = True
                except Exception:
                    ok = False
            self.send_json({"ok": ok})
        elif self.path == "/jobs/dismiss":
            jid = str(b.get("job_id", ""))
            ACTIVE_JOBS.pop(jid, None)
            save_active_jobs()
            self.send_json({"ok": True})
        elif self.path == "/jobs/finish":
            jid = str(b.get("job_id", ""))
            job = ACTIVE_JOBS.pop(jid, None) or {}
            dur = int(b.get("duration_sec") or max(0, int(time.time() - job.get("started_at", time.time()))))
            runs = load_runs(); runs.append({**b, "duration_sec": dur, "finished_at": int(time.time())}); save_runs(runs)
            save_active_jobs()
            self.send_json({"ok": True})
        else: self.send_json({"error": "not found"}, 404)
    def log_message(self, *args): pass

threading.Thread(target=sampler_loop, daemon=True).start()
print(f"Listening on http://{TS_IP}:9099", flush=True)
ThreadingHTTPServer((TS_IP, 9099), H).serve_forever()

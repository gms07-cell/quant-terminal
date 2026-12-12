"""Read actual native automation definitions, never invented schedule records."""
from datetime import datetime, timezone
import json
from pathlib import Path
import tomllib
import subprocess
import time

from .store import AGENT_HEARTBEAT_SECONDS, AGENT_STALE_SECONDS, agent_timestamp, now

_desktop_cache = (0, (), None)


def _scheduler(root):
    path = Path(root) / "scheduler.local.toml"
    if not path.is_file():
        return {}
    return tomllib.loads(path.read_text())


def schedule_directory(root):
    directory = _scheduler(root).get("directory", "state/automations")
    if not isinstance(directory, str) or not directory.strip():
        raise ValueError("Invalid scheduler directory")
    return Path(root) / Path(directory).expanduser()


def desktop_status(root):
    global _desktop_cache
    try:
        processes = _scheduler(root).get("processes", [])
        if not isinstance(processes, list) or not processes or not all(isinstance(p, str) and p for p in processes):
            return {"status": "unknown", "reason": "No scheduler process configured"}
        suffixes = tuple(processes)
        if time.monotonic() - _desktop_cache[0] < 15 and _desktop_cache[1] == suffixes:
            return _desktop_cache[2]
        proc = subprocess.run(["/bin/ps", "-A", "-o", "comm="], capture_output=True, text=True, timeout=2)
        if proc.returncode:
            raise OSError("Process inspection is unavailable")
        running = any(line.strip().endswith(suffixes) for line in proc.stdout.splitlines())
        result = {"status": "running" if running else "unavailable", "reason": "Desktop app process observed" if running else "Desktop app is stopped; local scheduled agents cannot run"}
    except (OSError, ValueError, subprocess.SubprocessError):
        return {"status": "unknown", "reason": "Desktop process availability could not be inspected"}
    _desktop_cache = (time.monotonic(), suffixes, result)
    return result


def _agent_records(store, query, params=()):
    agents = store.rows(query, params)
    history = {agent["id"]: [] for agent in agents}
    identifiers = list(history)
    # Keep callbacks even after the general event feed has rolled past them.
    for offset in range(0, len(identifiers), 500):
        batch = identifiers[offset:offset + 500]
        events = store.rows("SELECT at,kind,ref,payload FROM events WHERE ref IN (" + ",".join("?" for _ in batch) + ") AND kind LIKE 'agent_%' ORDER BY seq", batch)
        for event in events:
            try:
                payload = json.loads(event["payload"])
                event["payload"] = payload if isinstance(payload, dict) else {}
            except (TypeError, ValueError):
                event["payload"] = {}
            history[event["ref"]].append(event)
    observed = datetime.now(timezone.utc)
    for agent in agents:
        events = history[agent["id"]]
        gaps = [event["payload"]["gap_seconds"] for event in events
                if isinstance(event["payload"].get("gap_seconds"), (int, float))
                and not isinstance(event["payload"]["gap_seconds"], bool)
                and 0 <= event["payload"]["gap_seconds"] < float("inf")]
        reporting = {
            "expected_seconds": AGENT_HEARTBEAT_SECONDS, "stale_after_seconds": AGENT_STALE_SECONDS,
            "history_complete": any(event["kind"] == "agent_started" and event["payload"].get("heartbeat_tracking") == "explicit-v1" for event in events),
            "explicit_heartbeats": sum(event["kind"] == "agent_heartbeat" for event in events),
            "first_heartbeat_at": next((event["at"] for event in events if event["kind"] == "agent_heartbeat"), None),
            "max_gap_seconds": max(gaps) if gaps else None,
            "late_heartbeat_count": sum(gap > AGENT_HEARTBEAT_SECONDS for gap in gaps),
            "heartbeat_age_seconds": None,
        }
        agent["reporting"] = reporting
        try:
            started, heartbeat = agent_timestamp(agent["started_at"]), agent_timestamp(agent["heartbeat"])
            age = (observed - heartbeat).total_seconds()
            if age < -60 or heartbeat < started:
                raise ValueError("Agent heartbeat is in the future or before the recorded start")
            if agent["status"] == "running":
                if agent["ended_at"] is not None:
                    raise ValueError("Running agent already has an end timestamp")
            else:
                ended = agent_timestamp(agent["ended_at"])
                if ended < heartbeat or (ended - observed).total_seconds() > 60:
                    raise ValueError("Agent end timestamp is inconsistent")
            reporting["heartbeat_age_seconds"] = max(0, age)
        except ValueError as exc:
            agent.update(health="heartbeat_invalid", reason=str(exc) + "; inspect the retained lifecycle record")
            reporting["timestamp_error"] = str(exc)
            continue
        if agent["status"] == "running":
            if age > AGENT_STALE_SECONDS:
                agent.update(health="heartbeat_stale", reason="Agent has not reported activity for over 10 minutes; running state does not establish an active worker")
            elif age > AGENT_HEARTBEAT_SECONDS:
                agent.update(health="heartbeat_late", reason="Agent has not reported activity for over 5 minutes")
            else:
                agent.update(health="last_report_received", reason="Explicit agent lifecycle callback received; activity between callbacks is unknown")
        elif reporting["late_heartbeat_count"]:
            agent.update(health="heartbeat_late", reason="Recorded activity callbacks were more than 5 minutes apart; the reported outcome is unchanged")
    return agents


def outstanding_work(store):
    """Current unresolved work, attributed only through retained actual attempts."""
    rows = store.rows("""SELECT jobs.id,jobs.title,jobs.state,jobs.updated_at,jobs.payload,
        attempts.role,attempts.owner,agents.task_id FROM jobs
        LEFT JOIN attempts ON attempts.id=(SELECT latest.id FROM attempts AS latest
            WHERE latest.job_id=jobs.id ORDER BY latest.started_at DESC,latest.rowid DESC LIMIT 1)
        LEFT JOIN agents ON agents.id=attempts.owner
        WHERE jobs.state IN ('blocked_data','needs_input','failed')
        ORDER BY jobs.priority DESC,jobs.updated_at DESC,jobs.rowid DESC""")
    for row in rows:
        try:
            payload = json.loads(row.pop("payload"))
            payload = payload if isinstance(payload, dict) else {}
        except (TypeError, ValueError):
            payload = {}
        details = payload.get("blockers") or payload.get("questions") or payload.get("error")
        row["reason"] = "; ".join(str(item) for item in details) if isinstance(details, list) else str(details or "Inspect retained proposal and attempt history")
    return rows


def _work_counts(work):
    return {state: sum(job["state"] == state for job in work) for state in ("blocked_data", "needs_input", "failed")}


def _agent_work_resolution(store, agent):
    """A later completion can resolve work without changing the reported failure."""
    result = {"resolved": False, "completed_jobs": []}
    if not agent or agent["status"] not in {"blocked", "failed"}:
        return result
    jobs = store.rows("""SELECT DISTINCT jobs.id,jobs.state,jobs.payload FROM jobs
        JOIN attempts ON attempts.job_id=jobs.id WHERE attempts.owner=? ORDER BY jobs.id""", (agent["id"],))
    if not jobs:
        return result  # Infrastructure failure with no claimed work is unresolved.
    ended = store.rows("SELECT MAX(seq) AS seq FROM events WHERE ref=? AND kind=?", (agent["id"], "agent_" + agent["status"]))[0]["seq"]
    if ended is None:
        return result
    for job in jobs:
        if job["state"] != "completed":
            return result
        try:
            payload = json.loads(job["payload"])
            run_id = payload.get("last_run_id") if isinstance(payload, dict) else None
            if not isinstance(run_id, str):
                return result
            completed = store.rows("""SELECT runs.id,runs.ended_at,
                (SELECT MAX(seq) FROM events WHERE ref=runs.id AND kind='run_completed') AS completion_seq
                FROM runs JOIN versions ON versions.id=runs.version_id
                WHERE runs.id=? AND runs.status='completed' AND versions.job_id=?""", (run_id, job["id"]))
            if (not completed or completed[0]["completion_seq"] is None
                    or completed[0]["completion_seq"] <= ended
                    or agent_timestamp(completed[0]["ended_at"]) < agent_timestamp(agent["ended_at"])):
                return result
        except (TypeError, ValueError):
            return result
        result["completed_jobs"].append({"id": job["id"], "run_id": run_id})
    result.update(resolved=True, reason="All proposals attributed to this run have a subsequent completed experiment; the historical agent outcome is retained")
    return result


def schedules(store, work=None):
    registrations = store.setting("schedules") or []
    result = []
    desktop = desktop_status(store.root)
    work = outstanding_work(store) if work is None else work
    for record in registrations:
        entry = dict(record)
        try:
            source = schedule_directory(store.root) / record["id"] / "automation.toml"
            actual = tomllib.loads(source.read_text())
            if actual.get("id") != record["id"]:
                raise ValueError("Scheduler definition does not match the registered task")
            if actual.get("rrule"):
                entry.pop("schedule_label", None)
            entry.update(status=actual.get("status", "UNKNOWN"), name=actual.get("name"), rrule=actual.get("rrule"),
                         source=str(source), verified_at=now(), model=actual.get("model"), reasoning_effort=actual.get("reasoning_effort"),
                         kind=actual.get("kind"), execution_environment=actual.get("execution_environment"))
            entry["workspace"] = ", ".join(actual.get("cwds", [])) or "Not supplied by native scheduler"
            entry["project_id"] = actual.get("target", {}).get("project_id")
            entry["schedule_source"] = "Local task definition, read-only"
            entry["notification_policy"] = actual.get("notification_policy", "default")
        except (OSError, ValueError) as exc:
            entry.update(status="unverified", error=str(exc))
        runs = _agent_records(store, "SELECT * FROM agents WHERE task_id=? ORDER BY started_at DESC,rowid DESC", (record["id"],))
        entry["last_run"] = runs[0] if runs else None
        entry["last_non_idle_run"] = next((run for run in runs if run["status"] != "idle"), None)
        entry["active_runs"] = [run for run in runs if run["status"] == "running"]
        entry["outstanding_work"] = [job for job in work if job["task_id"] == record["id"]
                                     or (not job["task_id"] and job["role"] == record.get("role"))]
        entry["outstanding_counts"] = _work_counts(entry["outstanding_work"])
        entry["last_run_note"] = "Agent-reported lifecycle; a native run that fails before registration has no callback here"
        entry["native_status"] = entry["status"]
        latest = entry["last_run"]
        substantive = entry["last_non_idle_run"]
        entry["last_non_idle_resolution"] = _agent_work_resolution(store, substantive)
        entry["last_non_idle_resolved"] = entry["last_non_idle_resolution"]["resolved"]
        invalid = next((run for run in entry["active_runs"] if run.get("health") == "heartbeat_invalid"), None)
        stale = next((run for run in entry["active_runs"] if run.get("health") == "heartbeat_stale"), None)
        late = next((run for run in entry["active_runs"] if run.get("health") == "heartbeat_late"), None)
        attention = []
        if entry["outstanding_work"]:
            counts = entry["outstanding_counts"]
            states = [f"{counts[state]} {label}" for state, label in (("blocked_data", "data blocked"), ("needs_input", "needing input"), ("failed", "failed")) if counts[state]]
            attention.append("Outstanding proposals: " + ", ".join(states) + "; idle checks do not resolve this work")
        if substantive and substantive["status"] in {"failed", "blocked"} and not entry["last_non_idle_resolved"]:
            attention.append("Most recent non-idle run " + substantive["status"] + ": " + (substantive.get("summary") or "Inspect retained logs"))
        for reported in [latest] + ([substantive] if substantive != latest else []):
            if reported and reported.get("health") in {"heartbeat_late", "heartbeat_invalid"} and reported["status"] != "running":
                attention.append(reported["reason"])
        if invalid or stale or late:
            attention.append((invalid or stale or late)["reason"])
        entry["attention"] = attention
        entry["work_health"] = "attention" if entry["outstanding_work"] else "clear"
        if entry["status"] == "unverified":
            entry.update(health="unavailable", reason="Native task definition is missing or unreadable")
        elif entry["status"] != "ACTIVE":
            entry.update(health="paused", reason="Native schedule is not active")
        elif desktop["status"] == "unavailable":
            entry.update(health="unavailable", reason=desktop["reason"])
        elif invalid:
            entry.update(health="attention", reason=invalid["reason"])
        elif stale:
            entry.update(health="heartbeat_stale", reason=stale["reason"])
        elif attention:
            entry.update(health="attention", reason=" · ".join(attention))
        elif entry["active_runs"]:
            entry.update(health="running", reason="Agent lifecycle heartbeat received; native task activity between callbacks is unknown")
        else:
            entry.update(health="scheduled" if desktop["status"] == "running" else "unknown", reason="Scheduled; no current execution reported. Native quota/auth availability is not exposed." if desktop["status"] == "running" else desktop["reason"])
        result.append(entry)
    return result


def snapshot(store):
    from .engines import capabilities
    agents = _agent_records(store, "SELECT * FROM agents ORDER BY started_at DESC,rowid DESC LIMIT 100")
    work = outstanding_work(store)
    events = store.events(500)
    notifications = []
    for event in events:
        meaningful = event["kind"] in {"run_completed", "run_failed", "agent_failed", "agent_blocked", "alert_triggered", "lease_expired", "worker_failed"}
        if event["kind"] == "state_changed":
            meaningful = event.get("payload", {}).get("state") in {"proposed", "ready_to_build", "needs_input", "blocked_data", "failed"}
        if meaningful:
            notifications.append(event)
    return {"agents": agents, "schedules": schedules(store, work), "outstanding_work": work, "outstanding_counts": _work_counts(work), "events": events[:200], "notifications": notifications[:60], "desktop": desktop_status(store.root), "capabilities": capabilities(store.root),
            "limits": {"research_proposals_per_run": 2, "builder_claims_per_run": 1, "lease_minutes": 20, "max_claim_attempts": 3, "max_builder_repair_attempts": 2, "experiment_minutes": 15,
                       "agent_heartbeat_seconds": AGENT_HEARTBEAT_SECONDS, "agent_stale_seconds": AGENT_STALE_SECONDS},
            "cost_policy": "Local software and public data. No brokerage connection or order submission."}

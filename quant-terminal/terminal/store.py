"""Transactional shared queue. SQLite is written only through this service/CLI."""
from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import sqlite3
import subprocess
import time
import uuid


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def uid(prefix):
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def dumps(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False)


def digest(value):
    return hashlib.sha256(dumps(value).encode()).hexdigest()


MAX_ROLE_ATTEMPTS = 3  # One initial build and at most two software repairs.
EXECUTION_SECONDS = 900
AGENT_HEARTBEAT_SECONDS = 300
AGENT_STALE_SECONDS = 600


def agent_timestamp(value):
    """Agent callbacks must carry an offset; never silently assume local time."""
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("Timezone is missing")
        return parsed.astimezone(timezone.utc)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("Invalid agent timestamp") from exc


def agent_callback_details(previous, timestamp):
    details = {"previous_heartbeat": previous, "gap_seconds": None}
    try:
        gap = (agent_timestamp(timestamp) - agent_timestamp(previous)).total_seconds()
        if gap < 0:
            raise ValueError("Agent clock moved backwards")
        details.update(gap_seconds=gap, late=gap > AGENT_HEARTBEAT_SECONDS)
    except ValueError as exc:
        details["timestamp_error"] = str(exc)
    return details


def process_identity(pid):
    """Identify a local process, including its birth time, without trusting a PID alone."""
    if not isinstance(pid, int) or pid <= 0:
        return None
    try:
        result = subprocess.run(["/bin/ps", "-p", str(pid), "-o", "lstart=", "-o", "stat=", "-o", "pgid="],
                                capture_output=True, text=True, timeout=5)
        fields = result.stdout.split()
        if result.returncode and not result.stdout.strip() and not result.stderr.strip():
            return None
        if result.returncode or len(fields) < 7:
            raise RuntimeError("Cannot inspect the local execution process identity")
        if fields[-2].startswith("Z"):
            return None
        identity = {"pid": pid, "started": " ".join(fields[:-2]), "pgid": int(fields[-1])}
        # Linux exposes a more precise birth counter than ps's portable seconds.
        proc_stat = Path(f"/proc/{pid}/stat")
        if proc_stat.is_file():
            identity["birth_ticks"] = proc_stat.read_text().rsplit(")", 1)[1].split()[19]
        return identity
    except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
        # An inaccessible process table is not evidence that a worker died.
        raise RuntimeError("Cannot inspect the local execution process identity") from exc


def same_process(identity):
    return bool(identity and process_identity(identity.get("pid")) == identity)


def process_group_alive(pgid):
    if not isinstance(pgid, int) or pgid <= 1:
        return False
    try:
        os.killpg(pgid, 0)
        # An orphan may remain a zombie until the OS reaps it; it cannot execute.
        try:
            result = subprocess.run(["/bin/ps", "-axo", "pgid=,stat="], capture_output=True, text=True, timeout=5)
            if result.returncode == 0:
                return any(len(fields) == 2 and fields[0] == str(pgid) and not fields[1].startswith("Z")
                           for line in result.stdout.splitlines() if (fields := line.split()))
        except (OSError, subprocess.TimeoutExpired):
            pass
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        # Unknown ownership must never be interpreted as permission to overlap.
        return True


STATES = {"submitted", "researching", "proposed", "ready_to_build", "building", "validating", "backtesting", "completed", "needs_input", "blocked_data", "failed"}
TRANSITIONS = {
    "submitted": {"researching", "needs_input", "blocked_data"},
    "researching": {"proposed", "ready_to_build", "needs_input", "blocked_data", "failed"},
    "proposed": {"ready_to_build", "needs_input", "blocked_data"},
    "ready_to_build": {"building", "needs_input", "blocked_data"},
    "building": {"validating", "needs_input", "blocked_data", "failed"},
    "validating": {"backtesting", "needs_input", "blocked_data", "failed"},
    "backtesting": {"completed", "failed", "blocked_data"},
    "needs_input": {"submitted", "proposed", "ready_to_build"},
    "blocked_data": {"submitted", "proposed", "ready_to_build"},
    "failed": {"submitted", "ready_to_build"},
    "completed": set(),
}
REQUIRED_SPEC = ("universe", "signal", "target", "timing", "sizing", "exits", "risk_limits", "data", "costs", "benchmark", "evaluation")


def check_spec(spec):
    if not isinstance(spec, dict):
        raise ValueError("An explicit strategy specification is required")
    missing = [key for key in REQUIRED_SPEC if not spec.get(key)]
    if missing:
        raise ValueError("Specification needs: " + ", ".join(missing))
    if (not isinstance(spec["universe"], list) or not spec["universe"]
            or any(not isinstance(symbol, str) or not symbol.strip() for symbol in spec["universe"])):
        raise ValueError("Universe must list instruments")
    if spec.get("questions"):
        raise ValueError("Resolve material questions before marking ready")
    data = spec["data"]
    if not isinstance(data, dict) or data.get("verified") is not True or not data.get("source"):
        raise ValueError("Data must have a verified source and coverage")
    if not data.get("coverage"):
        raise ValueError("State actual data coverage")
    if not isinstance(spec["evaluation"], dict):
        raise ValueError("Evaluation must define chronological periods")
    evaluation = spec["evaluation"]
    if not evaluation.get("start") or not evaluation.get("end"):
        raise ValueError("Evaluation start and end are required")
    try:
        start, end = (date.fromisoformat(evaluation[key]) for key in ("start", "end"))
    except (TypeError, ValueError):
        raise ValueError("Evaluation dates must be ISO calendar dates")
    if start > end:
        raise ValueError("Evaluation dates are reversed")
    # The installed historical adapter uses only the existing development cache.
    if end >= date(2024, 1, 1):
        raise ValueError("This adapter cannot open the sealed 2024+ research partition")
    if not isinstance(spec.get("sources", []), list):
        raise ValueError("Sources must be a list")
    return digest(spec)


class Store:
    def __init__(self, root):
        self.root = Path(root).resolve()
        self.root.joinpath("state").mkdir(parents=True, exist_ok=True)
        self.path = self.root / "state/terminal.sqlite3"
        self.initialize()

    def connect(self):
        db = sqlite3.connect(self.path, timeout=15)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA busy_timeout=15000")
        return db

    @contextmanager
    def tx(self):
        db = self.connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def initialize(self):
        with closing(self.connect()) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
            CREATE TABLE IF NOT EXISTS jobs (
              id TEXT PRIMARY KEY, dedupe TEXT UNIQUE NOT NULL, title TEXT NOT NULL,
              state TEXT NOT NULL, priority INTEGER NOT NULL DEFAULT 50,
              payload TEXT NOT NULL, owner TEXT, lease_until TEXT,
              attempts INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS attempts (
              id TEXT PRIMARY KEY, job_id TEXT REFERENCES jobs(id), role TEXT, owner TEXT,
              started_at TEXT, ended_at TEXT, status TEXT, error TEXT);
            CREATE TABLE IF NOT EXISTS events (
              seq INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, kind TEXT NOT NULL,
              ref TEXT, message TEXT NOT NULL, payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS specs (
              hash TEXT PRIMARY KEY, job_id TEXT REFERENCES jobs(id), payload TEXT, created_at TEXT);
            CREATE TABLE IF NOT EXISTS versions (
              id TEXT PRIMARY KEY, job_id TEXT REFERENCES jobs(id), spec_hash TEXT REFERENCES specs(hash),
              code_hash TEXT, path TEXT, payload TEXT, created_at TEXT);
            CREATE TABLE IF NOT EXISTS runs (
              id TEXT PRIMARY KEY, version_id TEXT REFERENCES versions(id), status TEXT,
              started_at TEXT, ended_at TEXT, heartbeat TEXT, payload TEXT, result TEXT);
            CREATE TABLE IF NOT EXISTS execution_children (
              run_id TEXT REFERENCES runs(id), pid INTEGER, identity TEXT NOT NULL,
              registered_at TEXT NOT NULL, released_at TEXT,
              PRIMARY KEY(run_id,pid));
            CREATE TABLE IF NOT EXISTS agents (
              id TEXT PRIMARY KEY, role TEXT, task_id TEXT, status TEXT, started_at TEXT,
              ended_at TEXT, heartbeat TEXT, summary TEXT);
            CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS accounts (
              id TEXT PRIMARY KEY, name TEXT NOT NULL, version_id TEXT REFERENCES versions(id),
              state TEXT, capital REAL, cash REAL, positions TEXT, pending TEXT, config TEXT,
              created_at TEXT, updated_at TEXT, last_observation TEXT);
            CREATE TABLE IF NOT EXISTS paper_events (
              seq INTEGER PRIMARY KEY AUTOINCREMENT, account_id TEXT REFERENCES accounts(id),
              at TEXT, observation TEXT, kind TEXT, payload TEXT,
              UNIQUE(account_id, observation, kind));
            """)

    def event(self, db, kind, ref, message, payload=None):
        db.execute("INSERT INTO events(at,kind,ref,message,payload) VALUES(?,?,?,?,?)", (now(), kind, ref, message, dumps(payload or {})))

    def rows(self, query, params=()):
        with closing(self.connect()) as db:
            return [dict(row) for row in db.execute(query, params)]

    def get_job(self, job_id):
        rows = self.rows("SELECT * FROM jobs WHERE id=?", (job_id,))
        if not rows:
            raise KeyError("Unknown proposal")
        result = rows[0]
        result["payload"] = json.loads(result["payload"])
        result["attempt_history"] = self.rows("SELECT * FROM attempts WHERE job_id=? ORDER BY started_at,rowid", (job_id,))
        for role in ("researcher", "builder"):
            result[role + "_attempts"] = sum(a["role"] == role for a in result["attempt_history"])
        return result

    def jobs(self):
        rows = self.rows("""SELECT jobs.*,
            (SELECT COUNT(*) FROM attempts WHERE job_id=jobs.id AND role='researcher') AS researcher_attempts,
            (SELECT COUNT(*) FROM attempts WHERE job_id=jobs.id AND role='builder') AS builder_attempts
            FROM jobs ORDER BY priority DESC, created_at""")
        for row in rows:
            row["payload"] = json.loads(row["payload"])
        return rows

    def submit(self, payload):
        if not isinstance(payload, dict):
            raise ValueError("Submission must be an object")
        if any(not isinstance(payload.get(key, ""), str) for key in ("title", "description", "source_url")):
            raise ValueError("Title, description and source URL must be text")
        title = payload.get("title", "").strip()
        description = payload.get("description", "").strip()
        if not title or not description:
            raise ValueError("Title and idea, paper URL or research topic are required")
        if len(title) > 200 or len(description) > 30000:
            raise ValueError("Submission exceeds the text limit")
        canonical = (str(payload.get("source_url", "")).strip().lower().rstrip("/") + "\n" + description.strip().lower())
        key = hashlib.sha256(re.sub(r"\s+", " ", canonical).encode()).hexdigest()
        priority = payload.get("priority", 50)
        if isinstance(priority, bool) or not isinstance(priority, int) or not 0 <= priority <= 100:
            raise ValueError("Priority must be between 0 and 100")
        with self.tx() as db:
            existing = db.execute("SELECT id FROM jobs WHERE dedupe=?", (key,)).fetchone()
            if existing:
                return {"id": existing[0], "duplicate": True}
            job_id = uid("idea")
            db.execute("INSERT INTO jobs(id,dedupe,title,state,priority,payload,created_at,updated_at) VALUES(?,?,?,'submitted',?,?,?,?)", (job_id, key, title, priority, dumps(payload), now(), now()))
            self.event(db, "submitted", job_id, title)
        return self.get_job(job_id)

    def _recover(self, db):
        stale = db.execute("SELECT * FROM jobs WHERE owner IS NOT NULL AND lease_until<?", (now(),)).fetchall()
        for row in stale:
            attempt = db.execute("SELECT role FROM attempts WHERE job_id=? AND owner=? AND ended_at IS NULL ORDER BY started_at DESC LIMIT 1", (row["id"], row["owner"])).fetchone()
            role = attempt["role"] if attempt else ("researcher" if row["state"] == "researching" else "builder")
            count = db.execute("SELECT COUNT(*) FROM attempts WHERE job_id=? AND role=?", (row["id"], role)).fetchone()[0]
            state = "failed" if count >= MAX_ROLE_ATTEMPTS else ("submitted" if role == "researcher" else "ready_to_build")
            db.execute("UPDATE attempts SET ended_at=?,status='interrupted',error='Lease expired; original attempt retained' WHERE job_id=? AND owner=? AND ended_at IS NULL", (now(), row["id"], row["owner"]))
            db.execute("UPDATE jobs SET state=?,owner=NULL,lease_until=NULL,updated_at=? WHERE id=?", (state, now(), row["id"]))
            self.event(db, "lease_expired", row["id"], "Interrupted attempt retained; " + state)
        return len(stale)

    def recover(self):
        with self.tx() as db:
            return {"recovered": self._recover(db)}

    def claim(self, role, owner=None, job_id=None):
        if not isinstance(role, str) or role not in {"researcher", "builder"}:
            raise ValueError("Role must be researcher or builder")
        owner = uid(role) if owner is None else owner
        if not isinstance(owner, str) or not owner.strip() or len(owner) > 200:
            raise ValueError("Owner must be a nonempty identifier of at most 200 characters")
        with self.tx() as db:
            agent = self._registered_owner(db, owner, role)
            self._recover(db)
            # One owned job per worker. Repeated claims return the same lease.
            owned = db.execute("SELECT id FROM jobs WHERE owner=?", (owner,)).fetchone()
            if owned:
                selected = owned[0]
                if job_id is not None and job_id != selected:
                    raise ValueError("This owner already holds a different proposal")
                attempt = db.execute("SELECT role FROM attempts WHERE job_id=? AND owner=? AND ended_at IS NULL", (selected, owner)).fetchone()
                if not attempt or attempt["role"] != role:
                    raise ValueError("An owner cannot hold work for two different roles")
            else:
                if role == "builder":
                    active = db.execute("""SELECT jobs.id FROM jobs JOIN attempts ON attempts.job_id=jobs.id
                        WHERE jobs.owner IS NOT NULL AND jobs.lease_until>=? AND attempts.role='builder'
                        AND attempts.owner=jobs.owner AND attempts.ended_at IS NULL LIMIT 1""", (now(),)).fetchone()
                    if active:
                        return {"job": None, "owner": owner, "message": "Another builder holds the active build lease", "active_job_id": active["id"]}
                state = "submitted" if role == "researcher" else "ready_to_build"
                clause = " AND jobs.id=?" if job_id else ""
                args = (state, role, MAX_ROLE_ATTEMPTS, job_id) if job_id else (state, role, MAX_ROLE_ATTEMPTS)
                row = db.execute("""SELECT * FROM jobs WHERE state=? AND owner IS NULL AND
                    (SELECT COUNT(*) FROM attempts WHERE job_id=jobs.id AND role=?)<?""" + clause + " ORDER BY priority DESC,created_at LIMIT 1", args).fetchone()
                if not row:
                    return {"job": None, "owner": owner, "message": "No eligible work"}
                selected = row["id"]
                if agent and role == "builder" and db.execute(
                        "SELECT 1 FROM attempts WHERE owner=? AND role='builder' AND job_id<>? LIMIT 1", (owner, selected)).fetchone():
                    raise ValueError("A registered Builder run may claim only one proposal; start a new run for another proposal")
                lease = (datetime.now(timezone.utc) + timedelta(minutes=20)).isoformat(timespec="seconds")
                active = "researching" if role == "researcher" else "building"
                db.execute("UPDATE jobs SET owner=?,lease_until=?,state=?,attempts=attempts+1,updated_at=? WHERE id=?", (owner, lease, active, now(), selected))
                db.execute("INSERT INTO attempts VALUES(?,?,?,?,?,NULL,'running',NULL)", (uid("attempt"), selected, role, owner, now()))
                self.event(db, "claimed", selected, f"{role} claimed proposal", {"owner": owner})
        return {"job": self.get_job(selected), "owner": owner}

    def heartbeat(self, job_id, owner):
        with self.tx() as db:
            row = self._owned(db, job_id, owner)
            if not owner or not row["owner"]:
                raise ValueError("A live matching ownership lease is required")
            lease = (datetime.now(timezone.utc) + timedelta(minutes=20)).isoformat(timespec="seconds")
            db.execute("UPDATE jobs SET lease_until=?,updated_at=? WHERE id=?", (lease, now(), job_id))
        return {"lease_until": lease}

    def _owned(self, db, job_id, owner):
        row = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if not row:
            raise KeyError("Unknown proposal")
        if row["owner"] and (row["owner"] != owner or not row["lease_until"] or row["lease_until"] < now()):
            raise ValueError("A live matching ownership lease is required")
        if owner and row["owner"] != owner:
            raise ValueError("This worker no longer owns the job")
        if owner:
            self._registered_owner(db, owner)
        return row

    @staticmethod
    def _registered_owner(db, owner, role=None):
        agent = db.execute("SELECT * FROM agents WHERE id=?", (owner,)).fetchone()
        # Explicit manual owners remain supported; a registered identity cannot
        # silently regain authority after ending or change its recorded role.
        if agent:
            if agent["status"] != "running" or agent["ended_at"] is not None:
                raise ValueError("No active matching agent run for this owner")
            if role is not None and agent["role"] != role:
                raise ValueError("The registered agent role does not match the requested claim role")
        return agent

    def update_job(self, job_id, state, changes=None, owner=None):
        if not isinstance(state, str) or state not in STATES:
            raise ValueError("Unknown job state")
        changes = {} if changes is None else changes
        if not isinstance(changes, dict):
            raise ValueError("Proposal changes must be an object")
        reserved = {"active_run_id", "last_run_id", "spec_hash"} & changes.keys()
        if reserved:
            raise ValueError("Execution-maintained fields cannot be edited: " + ", ".join(sorted(reserved)))
        with self.tx() as db:
            row = self._owned(db, job_id, owner)
            if state != row["state"] and state not in TRANSITIONS[row["state"]]:
                raise ValueError(f"Cannot move {row['state']} to {state}")
            if row["state"] == "completed":
                raise ValueError("Completed proposals are immutable; submit a new version")
            if state != row["state"] and state in {"researching", "building", "backtesting", "completed"}:
                raise ValueError("Use an atomic claim or the experiment worker for execution lifecycle transitions")
            if state in {"submitted", "ready_to_build"}:
                role = "researcher" if state == "submitted" else "builder"
                count = db.execute("SELECT COUNT(*) FROM attempts WHERE job_id=? AND role=?", (job_id, role)).fetchone()[0]
                if count >= MAX_ROLE_ATTEMPTS:
                    raise ValueError(f"The {role} attempt budget is exhausted; inspect retained failures before a new proposal")
            payload = json.loads(row["payload"])
            for key in ("title", "description", "source_url", "attachment_path"):
                if key in changes and changes[key] != payload.get(key):
                    raise ValueError("Original submission fields are immutable; record discussion or submit a linked new proposal")
            built = db.execute("SELECT 1 FROM attempts WHERE job_id=? AND role='builder' LIMIT 1", (job_id,)).fetchone()
            if "spec" in changes and (built or row["state"] in {"building", "validating", "backtesting"}) and changes["spec"] != payload.get("spec"):
                raise ValueError("The claimed specification is frozen; material changes need a new proposal")
            payload.update(changes)
            if state in {"ready_to_build", "validating", "backtesting", "completed"}:
                spec_hash = check_spec(payload.get("spec"))
                db.execute("INSERT OR IGNORE INTO specs VALUES(?,?,?,?)", (spec_hash, job_id, dumps(payload["spec"]), now()))
                payload["spec_hash"] = spec_hash
            if state in {"needs_input", "blocked_data", "failed"} and not (payload.get("blockers") or payload.get("questions") or payload.get("error")):
                raise ValueError("Record the question, blocker or error")
            release = state in {"proposed", "ready_to_build", "needs_input", "blocked_data", "failed", "completed"}
            db.execute("UPDATE jobs SET state=?,payload=?,updated_at=?,owner=?,lease_until=? WHERE id=?", (state, dumps(payload), now(), None if release else row["owner"], None if release else row["lease_until"], job_id))
            if release:
                db.execute("UPDATE attempts SET ended_at=?,status=?,error=? WHERE job_id=? AND ended_at IS NULL", (now(), state, payload.get("error"), job_id))
            self.event(db, "state_changed", job_id, f"{row['state']} → {state}", {"state": state, "changes": changes})
        return self.get_job(job_id)

    def prioritize(self, job_id, priority):
        if isinstance(priority, bool) or not isinstance(priority, int) or not 0 <= priority <= 100:
            raise ValueError("Priority must be 0–100")
        with self.tx() as db:
            row = db.execute("SELECT state FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                raise KeyError("Unknown proposal")
            db.execute("UPDATE jobs SET priority=?,updated_at=? WHERE id=?", (priority, now(), job_id))
            self.event(db, "priority", job_id, f"Priority changed to {priority}")
        return self.get_job(job_id)

    def add_version(self, job_id, owner, code_path, metadata=None):
        code = Path(code_path).read_bytes()
        if not code or len(code) > 2_000_000:
            raise ValueError("Strategy code must be 1 byte to 2 MB")
        with self.tx() as db:
            job = self._owned(db, job_id, owner)
            if job["state"] not in {"building", "validating", "completed"}:
                raise ValueError("Claim the build before registering code")
            if job["state"] != "completed" and not job["owner"]:
                raise ValueError("Claim the build before registering code")
            if job["state"] == "completed" and not metadata:
                raise ValueError("A new version of a completed specification needs an explicit review record")
            spec = json.loads(job["payload"])["spec"]
            spec_hash = check_spec(spec)
            code_hash = hashlib.sha256(code).hexdigest()
            execution_fingerprint = self.execution_fingerprint()
            version_id = "v_" + hashlib.sha256((job_id + spec_hash + code_hash + digest(execution_fingerprint)).encode()).hexdigest()[:16]
            existing = db.execute("SELECT id FROM versions WHERE id=?", (version_id,)).fetchone()
            if existing:
                return {"id": version_id, "duplicate": True}
            folder = self.root / "strategies" / version_id
            recovery = self._publish_version_files(folder, code, spec)
            payload = {"spec": spec, "metadata": metadata or {}, "name": job["title"], "validated": False, "execution_fingerprint": execution_fingerprint}
            db.execute("INSERT OR IGNORE INTO specs VALUES(?,?,?,?)", (spec_hash, job_id, dumps(spec), now()))
            db.execute("INSERT INTO versions VALUES(?,?,?,?,?,?,?)", (version_id, job_id, spec_hash, code_hash, str(folder.relative_to(self.root)), dumps(payload), now()))
            self.event(db, "version_frozen", version_id, job["title"], {"spec_hash": spec_hash, "code_hash": code_hash})
            if recovery:
                self.event(db, "version_registration_recovered", version_id, "Uncommitted version artifacts retained and registration recovered", recovery)
        return self.version(version_id)

    def _publish_version_files(self, folder, code, spec):
        """Publish complete files; recover the filesystem/SQLite commit boundary.

        Called only while the write transaction confirms there is no registered
        version. A failed registration must never overwrite published evidence.
        Staging and conflicting unregistered files remain available for audit.
        """
        recovery = None
        if folder.exists():
            try:
                complete = ((folder / "strategy.py").read_bytes() == code
                            and digest(json.loads((folder / "spec.json").read_text())) == digest(spec))
            except (OSError, ValueError, TypeError):
                complete = False
            if complete:
                return {"action": "adopted_matching_uncommitted_files", "path": str(folder.relative_to(self.root))}
            archive = folder.parent / ".interrupted" / (folder.name + "." + uid("registration"))
            archive.parent.mkdir(parents=True, exist_ok=True)
            folder.rename(archive)
            recovery = {"action": "retained_conflicting_uncommitted_files", "path": str(archive.relative_to(self.root))}
        stage = folder.parent / ".pending" / (folder.name + "." + uid("registration"))
        stage.mkdir(parents=True)
        for name, content in (("strategy.py", code), ("spec.json", dumps(spec).encode())):
            with (stage / name).open("xb") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
        stage.rename(folder)
        return recovery

    def versions(self):
        rows = self.rows("SELECT * FROM versions ORDER BY created_at DESC,rowid DESC")
        fingerprint = self.execution_fingerprint()
        for row in rows:
            row["payload"] = json.loads(row["payload"])
            row["execution_compatible"] = row["payload"].get("execution_fingerprint") == fingerprint
            row["execution_blocker"] = None if row["execution_compatible"] else "Execution code changed since this version was frozen; retain this historical result and register a reviewed new version to run again."
        return rows

    def version(self, version_id):
        matches = [row for row in self.versions() if row["id"] == version_id]
        if not matches:
            raise KeyError("Unknown strategy version")
        return matches[0]

    def verify_version(self, version_id):
        version = self.version(version_id)
        folder = self.root / version["path"]
        if hashlib.sha256((folder / "strategy.py").read_bytes()).hexdigest() != version["code_hash"]:
            raise ValueError("Frozen strategy code changed; create a new version")
        if digest(json.loads((folder / "spec.json").read_text())) != version["spec_hash"]:
            raise ValueError("Frozen specification changed; create a new version")
        if version["payload"].get("execution_fingerprint") != self.execution_fingerprint():
            raise ValueError("Execution code or dependency manifest changed; register and validate a new version")
        return version

    def execution_fingerprint(self):
        paths = ("terminal/engines.py", "terminal/paper.py", "integrations/candidate_runner.py", "integrations/qlib_predictions.py",
                 "integrations/TerminalAlgorithm/TerminalAlgorithm.cs", "integrations/TerminalAlgorithm/bin/Release/TerminalAlgorithm.dll",
                 "integrations/build-info.json", "integrations/qlib-requirements.lock")
        return {p: hashlib.sha256((self.root / p).read_bytes()).hexdigest() for p in paths if (self.root / p).is_file()}

    def launch_run(self, version_id, owner=None):
        version = self.verify_version(version_id)
        with self.tx() as db:
            existing = db.execute("SELECT id FROM runs WHERE version_id=? AND status IN ('queued','running')", (version_id,)).fetchone()
            if existing:
                return {"id": existing[0], "duplicate": True}
            job = self._owned(db, version["job_id"], owner)
            if job["state"] not in {"validating", "completed"}:
                raise ValueError("Record correctness review and move the job to validating first")
            run_id = uid("run")
            if job["state"] == "validating":
                if not job["owner"]:
                    raise ValueError("Claim the build before launching its first run")
                job_payload = json.loads(job["payload"])
                job_payload["active_run_id"] = run_id
                db.execute("UPDATE jobs SET state='backtesting',payload=?,updated_at=? WHERE id=?", (dumps(job_payload), now(), job["id"]))
            attempt = db.execute("SELECT id FROM attempts WHERE job_id=? AND role='builder' AND owner=? AND ended_at IS NULL", (job["id"], owner)).fetchone()
            payload = {"spec": version["payload"]["spec"], "spec_hash": version["spec_hash"], "code_hash": version["code_hash"], "job_id": version["job_id"], "owner": owner,
                       "builder_attempt_id": attempt["id"] if attempt else None, "phase": "Queued", "progress": None, "output": f"output/{run_id}"}
            db.execute("INSERT INTO runs VALUES(?,?,'queued',?,NULL,?,?,NULL)", (run_id, version_id, now(), now(), dumps(payload)))
            self.event(db, "run_queued", run_id, version["payload"]["name"])
        return self.run(run_id)

    def runs(self):
        rows = self.rows("SELECT * FROM runs ORDER BY started_at DESC,rowid DESC")
        for row in rows:
            row["payload"] = json.loads(row["payload"])
            row["result"] = json.loads(row["result"]) if row["result"] else None
        return rows

    def run(self, run_id):
        matches = [row for row in self.runs() if row["id"] == run_id]
        if not matches:
            raise KeyError("Unknown run")
        return matches[0]

    @contextmanager
    def execution_lock(self):
        """A local execution fence, also inherited by each native engine process.

        Close rather than explicitly unlock: an orphaned child sharing the open
        file description must retain the flock after its parent disappears.
        The lock file is permanent; replacing/unlinking it would split the fence.
        """
        handle = (self.root / "state/execution.lock").open("a+b")
        try:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                handle.close()
                yield None
            else:
                yield handle
        finally:
            handle.close()

    @staticmethod
    def _execution_owned(row, execution_token):
        payload = json.loads(row["payload"])
        expected = payload.get("execution_token")
        if expected and expected != execution_token:
            raise ValueError("A matching execution reservation token is required")
        return payload

    def reserve_run(self, run_id, worker_pid=None):
        """Reserve one execution transactionally; the caller must also hold execution_lock."""
        worker_pid = worker_pid or os.getpid()
        identity = process_identity(worker_pid)
        if not identity:
            raise ValueError("Cannot identify the execution worker")
        with self.tx() as db:
            row = db.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
            if not row:
                raise KeyError("Unknown run")
            if row["status"] != "queued":
                return None
            if db.execute("SELECT 1 FROM runs WHERE status='running' LIMIT 1").fetchone():
                return None
            if db.execute("SELECT 1 FROM execution_children WHERE released_at IS NULL LIMIT 1").fetchone():
                return None
            payload = json.loads(row["payload"])
            if payload.get("owner"):
                job = db.execute("SELECT * FROM jobs WHERE id=?", (payload["job_id"],)).fetchone()
                jp = json.loads(job["payload"])
                # A queued run is tied to the original build, even if an owner ID is reused.
                if (job["state"] != "backtesting" or job["owner"] != payload["owner"]
                        or not job["lease_until"] or job["lease_until"] < now()
                        or jp.get("active_run_id") != run_id):
                    self._finish_run(db, row, {}, "Original build lease ended before execution; partial evidence retained")
                    return None
            payload.update(worker_pid=worker_pid, worker_identity=identity,
                           execution_token=uid("execution"), execution_started_at=now(),
                           execution_deadline=(datetime.now(timezone.utc) + timedelta(seconds=EXECUTION_SECONDS)).isoformat(timespec="seconds"),
                           phase="Verifying frozen inputs")
            db.execute("UPDATE runs SET status='running',heartbeat=?,payload=? WHERE id=?", (now(), dumps(payload), run_id))
            self.event(db, "run_reserved", run_id, "Exclusive local experiment execution reserved", {"worker_pid": worker_pid})
        return self.run(run_id)

    def heartbeat_run(self, run_id, execution_token):
        with self.tx() as db:
            row = db.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
            if not row or row["status"] != "running":
                raise ValueError("Run is not active")
            payload = self._execution_owned(row, execution_token)
            db.execute("UPDATE runs SET heartbeat=? WHERE id=?", (now(), run_id))
            if payload.get("owner"):
                job = db.execute("SELECT * FROM jobs WHERE id=?", (payload["job_id"],)).fetchone()
                jp = json.loads(job["payload"])
                attempt = db.execute("SELECT id FROM attempts WHERE job_id=? AND owner=? AND ended_at IS NULL", (job["id"], payload["owner"])).fetchone()
                if (job["owner"] == payload["owner"] and job["lease_until"] and job["lease_until"] >= now()
                        and jp.get("active_run_id") == run_id
                        and (not payload.get("builder_attempt_id") or (attempt and attempt["id"] == payload["builder_attempt_id"]))):
                    lease = (datetime.now(timezone.utc) + timedelta(minutes=20)).isoformat(timespec="seconds")
                    db.execute("UPDATE jobs SET lease_until=?,updated_at=? WHERE id=?", (lease, now(), job["id"]))

    def register_run_child(self, run_id, execution_token, pid):
        """Called by the child trampoline, before exec, while its inherited flock is held."""
        identity = process_identity(pid)
        if pid != os.getpid() or pid <= 1 or not identity or identity["pgid"] != pid:
            raise ValueError("Native child must own its isolated process group")
        with self.tx() as db:
            row = db.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
            if not row or row["status"] != "running":
                raise ValueError("Run is not active")
            self._execution_owned(row, execution_token)
            db.execute("INSERT INTO execution_children VALUES(?,?,?,?,NULL)", (run_id, pid, dumps(identity), now()))
        return identity

    def _release_finished_children(self):
        for row in self.rows("SELECT * FROM execution_children WHERE released_at IS NULL"):
            identity = json.loads(row["identity"])
            if not process_group_alive(identity["pgid"]):
                with self.tx() as db:
                    db.execute("UPDATE execution_children SET released_at=? WHERE run_id=? AND pid=? AND identity=? AND released_at IS NULL",
                               (now(), row["run_id"], row["pid"], row["identity"]))

    def terminate_run_children(self, run_id):
        """Stop only groups whose registered leader still has the same birth identity.

        An unidentifiable orphan group is left fenced for explicit inspection;
        a stale/reused PID is never authority to signal an unrelated process.
        """
        for row in self.rows("SELECT * FROM execution_children WHERE run_id=? AND released_at IS NULL", (run_id,)):
            identity = json.loads(row["identity"])
            if (identity["pgid"] <= 1 or identity["pgid"] == os.getpgrp()
                    or identity["pgid"] != identity["pid"] or not same_process(identity)):
                continue
            try:
                os.killpg(identity["pgid"], signal.SIGTERM)
                deadline = time.monotonic() + 1
                while same_process(identity) and time.monotonic() < deadline:
                    time.sleep(.05)
                if same_process(identity):
                    os.killpg(identity["pgid"], signal.SIGKILL)
            except ProcessLookupError:
                pass
        self._release_finished_children()

    def recover_runs(self, lock_handle=None):
        """Recover abandoned reservations without opening a gap around surviving engines."""
        for row in self.rows("""SELECT id,payload FROM runs WHERE status='running'
                             OR id IN (SELECT run_id FROM execution_children WHERE released_at IS NULL)"""):
            payload = json.loads(row["payload"])
            if payload.get("execution_deadline") and payload["execution_deadline"] < now():
                self.terminate_run_children(row["id"])
        self._release_finished_children()
        if lock_handle is None:
            with self.execution_lock() as handle:
                if handle is None:
                    return {"recovered": 0, "active": True}
                return self._recover_runs_locked()
        return self._recover_runs_locked()

    def _recover_runs_locked(self):
        recovered = 0
        children = self.rows("SELECT DISTINCT run_id FROM execution_children WHERE released_at IS NULL")
        child_runs = {row["run_id"] for row in children}
        active = bool(child_runs)
        for record in self.rows("SELECT * FROM runs WHERE status='running'"):
            payload = json.loads(record["payload"])
            identity = payload.get("worker_identity")
            alive = same_process(identity) if identity else bool(process_identity(payload.get("worker_pid")))
            # Old dispatchers marked running before spawning. Allow that startup window.
            starting = not payload.get("worker_pid") and (datetime.now(timezone.utc) - datetime.fromisoformat(record["heartbeat"])).total_seconds() < 180
            if alive or starting or record["id"] in child_runs:
                active = True
                continue
            try:
                self.finish_run(record["id"], {}, error="Worker interrupted; partial artifacts retained. Explicit retry creates a new run.",
                                execution_token=payload.get("execution_token"))
                recovered += 1
            except ValueError:
                # A late result can finish the same reservation while recovery checks it.
                if self.run(record["id"])["status"] in {"queued", "running"}:
                    raise
        return {"recovered": recovered, "active": active}

    def progress(self, run_id, phase, progress=None, execution_token=None):
        with self.tx() as db:
            row = db.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
            if not row or row["status"] != "running":
                raise ValueError("Run is not active")
            payload = self._execution_owned(row, execution_token)
            payload.update(phase=str(phase))
            if progress is not None:
                payload["progress"] = max(0, min(1, float(progress)))
            db.execute("UPDATE runs SET status='running',heartbeat=?,payload=? WHERE id=?", (now(), dumps(payload), run_id))
            self.event(db, "run_progress", run_id, str(phase))

    def finish_run(self, run_id, result, error=None, execution_token=None):
        with self.tx() as db:
            row = db.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
            if not row or row["status"] not in {"queued", "running"}:
                raise ValueError("Completed run records are immutable")
            self._execution_owned(row, execution_token)
            self._finish_run(db, row, result, error)
        return self.run(run_id)

    def _finish_run(self, db, row, result, error=None):
        run_id = row["id"]
        status = "failed" if error else "completed"
        result = dict(result or {})
        if error:
            result["error"] = str(error)
        db.execute("UPDATE runs SET status=?,ended_at=?,heartbeat=?,result=? WHERE id=?", (status, now(), now(), dumps(result), run_id))
        payload = json.loads(row["payload"])
        job = db.execute("SELECT * FROM jobs WHERE id=?", (payload["job_id"],)).fetchone()
        jp = json.loads(job["payload"])
        if job["state"] == "backtesting" and job["owner"] == payload.get("owner") and job["lease_until"] and job["lease_until"] >= now() and jp.get("active_run_id") == run_id:
            jp.update(last_run_id=run_id, verdict=result.get("verdict", error))
            if error:
                jp["error"] = str(error)
            db.execute("UPDATE jobs SET state=?,owner=NULL,lease_until=NULL,payload=?,updated_at=? WHERE id=?", (status, dumps(jp), now(), job["id"]))
            db.execute("UPDATE attempts SET ended_at=?,status=?,error=? WHERE job_id=? AND ended_at IS NULL", (now(), status, error, job["id"]))
        self.event(db, "run_" + status, run_id, str(error or result.get("verdict", "Historical experiment completed")))

    def agent_begin(self, role, task_id=None):
        if not isinstance(role, str) or role not in {"researcher", "builder", "verification"}:
            raise ValueError("Unknown agent role")
        if task_id is not None and (not isinstance(task_id, str) or not task_id.strip() or len(task_id) > 200):
            raise ValueError("Task ID must be a nonempty string of at most 200 characters")
        agent_id = uid(role)
        with self.tx() as db:
            timestamp = now()
            db.execute("INSERT INTO agents VALUES(?,?,?,'running',?,NULL,?,'')", (agent_id, role, task_id, timestamp, timestamp))
            self.event(db, "agent_started", agent_id, f"{role} run started", {"task_id": task_id, "heartbeat_tracking": "explicit-v1"})
        return {"id": agent_id, "role": role}

    @staticmethod
    def _active_agent(db, agent_id):
        if not isinstance(agent_id, str) or not agent_id.strip() or len(agent_id) > 200:
            raise ValueError("Agent ID must be a nonempty string of at most 200 characters")
        agent = db.execute("SELECT * FROM agents WHERE id=?", (agent_id,)).fetchone()
        if not agent or agent["status"] != "running" or agent["ended_at"] is not None:
            raise ValueError("No active matching agent run; it has ended or is unknown")
        return agent

    def agent_heartbeat(self, agent_id):
        """Record only a callback actually sent by the agent, without renewing jobs."""
        with self.tx() as db:
            agent = self._active_agent(db, agent_id)
            timestamp = now()
            details = agent_callback_details(agent["heartbeat"], timestamp)
            db.execute("UPDATE agents SET heartbeat=? WHERE id=?", (timestamp, agent_id))
            self.event(db, "agent_heartbeat", agent_id, "Agent explicitly reported activity", details)
        return {"id": agent_id, "heartbeat": timestamp, **details}

    def agent_end(self, agent_id, status, summary):
        if not isinstance(status, str) or status not in {"completed", "failed", "blocked", "idle"}:
            raise ValueError("Invalid final agent state")
        if not isinstance(summary, str) or len(summary) > 30000:
            raise ValueError("Agent summary must be text of at most 30000 characters")
        with self.tx() as db:
            agent = self._active_agent(db, agent_id)
            owned = db.execute("SELECT id FROM jobs WHERE owner=? LIMIT 1", (agent_id,)).fetchone()
            if owned:
                raise ValueError("Release or finish owned proposal " + owned["id"] + " before ending the agent run (recover an expired lease first)")
            timestamp = now()
            # End is its own callback. Preserve the last actual heartbeat and
            # the gap preceding completion instead of making a late run look fresh.
            db.execute("UPDATE agents SET status=?,ended_at=?,summary=? WHERE id=?", (status, timestamp, summary, agent_id))
            self.event(db, "agent_" + status, agent_id, summary, agent_callback_details(agent["heartbeat"], timestamp))
        return {"id": agent_id, "status": status}

    def setting(self, key, value=None):
        if value is not None:
            with self.tx() as db:
                db.execute("INSERT INTO settings VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, dumps(value)))
        rows = self.rows("SELECT value FROM settings WHERE key=?", (key,))
        return json.loads(rows[0]["value"]) if rows else None

    def events(self, limit=120):
        rows = self.rows("SELECT * FROM events ORDER BY seq DESC LIMIT ?", (min(500, int(limit)),))
        for row in rows:
            row["payload"] = json.loads(row["payload"])
        return rows

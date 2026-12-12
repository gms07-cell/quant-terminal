"""Read observed service health without requiring HTTP or process-table access.

This is diagnostic evidence only. It never starts a service, executes a candidate,
grants permissions, or substitutes for the launcher's HTTP identity check.
"""
from datetime import datetime, timezone


def recorded_status(store, clock=None):
    record = store.setting("service_health")
    result = {"status": "unknown", "evidence": "Recorded local service heartbeat; HTTP reachability is not tested",
              "message": "No service heartbeat has been recorded", "record": record}
    if not isinstance(record, dict):
        return result
    if record.get("root") != str(store.root.resolve()):
        return {**result, "message": "Heartbeat belongs to a different application root"}
    try:
        observed = datetime.fromisoformat(record["now"])
        if observed.tzinfo is None:
            raise ValueError("Timestamp needs a timezone")
        age = ((clock or datetime.now(timezone.utc)) - observed).total_seconds()
        if age < 0:
            raise ValueError("Timestamp is in the future")
    except (KeyError, TypeError, ValueError):
        return {**result, "message": "Service heartbeat has an invalid observation timestamp"}
    result["age_seconds"] = round(age, 1)
    if record.get("background_status") == "stopped":
        return {**result, "status": "stopped", "message": "Service reported that its background loop stopped"}
    if age > 90:
        return {**result, "status": "stale", "message": "Service heartbeat is overdue; its current state is unverified"}
    if record.get("status") not in {"ok", "degraded"}:
        return {**result, "message": "Service heartbeat has an unknown health state"}
    return {**result, "status": "observed" if record["status"] == "ok" else "degraded",
            "message": "Recent service heartbeat observed" if record["status"] == "ok" else "Service reports a background problem"}

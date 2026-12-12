"""Bounded, free, provenance-preserving prediction-market history acquisition.

This is an offline research dataset, not an execution feed. It neither reads the
ETF archive nor writes queue/account state. Network I/O occurs only in ingest().
"""
from __future__ import annotations

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import statistics
import threading
import time
from urllib.parse import urlencode
import uuid


UTC = timezone.utc
FLOOR = int(datetime(2026, 1, 1, tzinfo=UTC).timestamp())
CEILING = int(datetime(2027, 1, 1, tzinfo=UTC).timestamp())
GAMMA = "https://gamma-api.polymarket.com"
DATA = "https://data-api.polymarket.com"
BUCKET_SECONDS = 10800
MAX_RESPONSE = 12_000_000
SOURCES = [
    "https://docs.polymarket.com/api-reference/markets/list-markets",
    "https://docs.polymarket.com/api-reference/markets/get-a-tokens-price-history",
    "https://docs.polymarket.com/api-reference/markets/get-resolution-state",
]


def now():
    return datetime.now(UTC)


def stamp(value=None):
    return (value or now()).astimezone(UTC).isoformat().replace("+00:00", "Z")


def epoch(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        if isinstance(value, (int, float)):
            return int(value) if math.isfinite(value) else None
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            return None
        return int(parsed.timestamp())
    except (TypeError, ValueError, OverflowError):
        return None


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def write_json(path, value):
    """Exclusive creation: completed snapshots are never overwritten."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()
    with path.open("xb") as handle:
        handle.write(raw)
    return digest(raw)


def json_array(value):
    if isinstance(value, list):
        return value
    try:
        decoded = json.loads(value)
        return decoded if isinstance(decoded, list) else []
    except (TypeError, ValueError):
        return []


def asset_ids(market):
    """Protocol-v2 positions and legacy CTF tokens must not be interchanged."""
    field = "positionIds" if market.get("version") == "v2" else "clobTokenIds"
    ids = [str(value) for value in json_array(market.get(field))]
    if len(ids) != 2 or len(set(ids)) != 2 or any(not re.fullmatch(r"[0-9]+", value) for value in ids):
        raise ValueError("Binary market requires two distinct numeric outcome asset identifiers")
    return ids


def eligible(market):
    """No price, turnover, realized outcome or history availability is consulted."""
    start, created, end = [epoch(market.get(k)) for k in ("startDate", "createdAt", "endDate")]
    cutoff = int(datetime(2026, 11, 1, tzinfo=UTC).timestamp())
    if start is None or created is None or end is None:
        return False, "missing_dates"
    if not (FLOOR <= start < cutoff and FLOOR <= created < cutoff):
        return False, "outside_2026_Jan_Oct_cohort"
    if end - start < 7 * 86400:
        return False, "advertised_duration_below_7_days"
    if len(json_array(market.get("outcomes"))) != 2:
        return False, "not_binary"
    try:
        asset_ids(market)
    except ValueError:
        return False, "invalid_asset_ids"
    if not re.fullmatch(r"0x[0-9a-fA-F]{64}", str(market.get("conditionId", ""))):
        return False, "missing_condition_id"
    return True, None


def event_id(market):
    events = market.get("events") or []
    ids = sorted(str(event["id"]) for event in events if isinstance(event, dict) and event.get("id") is not None)
    return ids[0] if ids else "market:" + str(market["id"])


def selection_key(market):
    return digest(("prediction-research-2026-v1:" + str(market["id"])).encode())


def select_markets(markets, maximum):
    """Balanced month/status strata, then fill spare slots; one market per event."""
    groups = {}
    rejected = Counter()
    for market in markets:
        ok, reason = eligible(market)
        if not ok:
            rejected[reason] += 1
            continue
        month = datetime.fromtimestamp(epoch(market["startDate"]), UTC).month
        groups.setdefault((month, bool(market.get("closed"))), []).append(market)
    quota = max(1, maximum // 20)
    chosen, used_events = [], set()
    for key in sorted(groups):
        count = 0
        for market in sorted(groups[key], key=selection_key):
            eid = event_id(market)
            if eid in used_events:
                continue
            chosen.append(market)
            used_events.add(eid)
            count += 1
            if count >= quota or len(chosen) >= maximum:
                break
        if len(chosen) >= maximum:
            break
    pool = sorted((m for rows in groups.values() for m in rows), key=selection_key)
    for market in pool:
        if len(chosen) >= maximum:
            break
        eid = event_id(market)
        if eid not in used_events:
            chosen.append(market)
            used_events.add(eid)
    return sorted(chosen, key=lambda m: str(m["id"])), dict(rejected)


def normalize_history(rows, *, until, first_allowed=FLOOR):
    """Validate, deduplicate, and isolate special ticks without filling gaps."""
    points, specials, counts = {}, {}, Counter()
    for row in rows:
        if not isinstance(row, dict):
            counts["invalid_shape"] += 1
            continue
        t, p, width = row.get("timestamp"), row.get("price"), row.get("resolution_seconds")
        if (isinstance(t, bool) or not isinstance(t, int) or isinstance(p, bool)
                or not isinstance(p, (int, float)) or not math.isfinite(p) or not 0 <= p <= 1
                or isinstance(width, bool) or not isinstance(width, int) or width < 0):
            counts["invalid_values"] += 1
            continue
        if not max(FLOOR, first_allowed) <= t <= min(until, CEILING - 1):
            counts["outside_frozen_time_bounds"] += 1
            continue
        item = {"timestamp": t, "price": float(p), "resolution_seconds": width}
        target = specials if width == 0 else points
        if t in target:
            if target[t] != item:
                counts["conflicting_duplicate_timestamp"] += 1
                # Conflicts are excluded entirely, not resolved by favorable price.
                target[t] = None
            else:
                counts["identical_duplicate"] += 1
        else:
            target[t] = item
    history = [points[t] for t in sorted(points) if points[t] is not None]
    special = [specials[t] for t in sorted(specials) if specials[t] is not None]
    gaps = [b["timestamp"] - a["timestamp"] for a, b in zip(history, history[1:])]
    span = history[-1]["timestamp"] - history[0]["timestamp"] if len(history) > 1 else 0
    expected = span // BUCKET_SECONDS + 1 if history else 0
    coverage = {
        "normal_observations": len(history), "special_observations": len(special),
        "first_timestamp": history[0]["timestamp"] if history else None,
        "last_timestamp": history[-1]["timestamp"] if history else None,
        "span_days": span / 86400,
        "median_gap_seconds": statistics.median(gaps) if gaps else None,
        "max_gap_seconds": max(gaps) if gaps else None,
        "gaps_over_12_hours": sum(gap > 43200 for gap in gaps),
        "expected_3_hour_slots_in_observed_span": expected,
        "observations_per_expected_slot": len(history) / expected if expected else None,
        "resolution_seconds_present": sorted(set(row["resolution_seconds"] for row in history)),
        "rejected_or_duplicate_counts": dict(counts),
        "usable_for_screening": len(history) >= 16 and span >= 7 * 86400,
    }
    return history, special, coverage


class ArchiveClient:
    def __init__(self, directory, *, transport=None, clock=now, max_requests=1500):
        self.directory, self.clock = Path(directory), clock
        self.transport = transport or self.download
        self.lock = threading.Lock()
        self.requests = []
        self.max_requests = max_requests
        self.request_count = 0

    @staticmethod
    def download(url):
        import requests
        response = requests.get(url, timeout=20, headers={"Accept": "application/json", "User-Agent": "QuantTerminal/1.0 personal-research"})
        raw = response.content
        if len(raw) > MAX_RESPONSE:
            raise ValueError("Response exceeds 12 MB bound")
        return response.status_code, raw, {k: response.headers.get(k) for k in ("date", "content-type", "retry-after")}

    def get(self, endpoint, params):
        if endpoint not in {GAMMA + "/markets", DATA + "/v2/prices-history", DATA + "/v2/resolutions"}:
            raise ValueError("Endpoint is outside the read-only research allowlist")
        url = endpoint + "?" + urlencode(params)
        for attempt in range(3):
            with self.lock:
                if self.request_count >= self.max_requests:
                    raise RuntimeError("Frozen request budget exhausted")
                self.request_count += 1
                number = self.request_count
            requested = stamp(self.clock())
            record = {"request_number": number, "url": url, "requested_at": requested, "attempt": attempt + 1}
            try:
                status, raw, headers = self.transport(url)
                if len(raw) > MAX_RESPONSE:
                    raise ValueError("Response exceeds 12 MB bound")
                filename = f"raw/{number:05d}-{digest(raw)[:16]}.body"
                path = self.directory / filename
                path.parent.mkdir(exist_ok=True)
                with path.open("xb") as handle:
                    handle.write(raw)
                record.update(status=status, fetched_at=stamp(self.clock()), response_path=filename,
                              sha256=digest(raw), bytes=len(raw), headers=headers)
                if status >= 400:
                    raise RuntimeError(f"HTTP {status}: {raw[:250].decode('utf-8', errors='replace')}")
                payload = json.loads(raw)
                record["ok"] = True
                write_json(self.directory / f"raw/{number:05d}.request.json", record)
                with self.lock:
                    self.requests.append(record)
                return payload, record
            except Exception as exc:
                record.update(ok=False, error=str(exc)[:500], completed_at=stamp(self.clock()))
                write_json(self.directory / f"raw/{number:05d}.request.json", record)
                with self.lock:
                    self.requests.append(record)
                retryable = record.get("status") in {429, 500, 502, 503, 504} or "timeout" in str(exc).lower()
                delay = record.get("headers", {}).get("retry-after")
                try:
                    wait = max(1, float(delay)) if delay else 2 ** attempt
                except (TypeError, ValueError):
                    wait = 2 ** attempt
                if not retryable or attempt == 2 or wait > 5:
                    raise
                time.sleep(wait)
        raise RuntimeError("Unreachable retry state")

    def history(self, asset_id):
        rows, refs, seen = [], [], set()
        params = {"token_id": str(asset_id), "interval": "max", "bucket_seconds": BUCKET_SECONDS}
        for _ in range(20):
            payload, record = self.get(DATA + "/v2/prices-history", params)
            refs.append(record["request_number"])
            if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
                raise ValueError("Price-history response must contain a data array")
            rows.extend(payload["data"])
            page = payload.get("pagination") or {}
            cursor = page.get("next_cursor")
            if not cursor:
                if page.get("has_more"):
                    raise ValueError("Provider reports more history but omits next_cursor")
                return rows, refs
            if cursor in seen:
                raise ValueError("Provider repeated a history pagination cursor")
            seen.add(cursor)
            params = {"token_id": str(asset_id), "interval": "max", "bucket_seconds": BUCKET_SECONDS, "cursor": cursor}
        raise ValueError("History exceeded frozen 20-page bound")


def acquisition_spec(max_markets, clock=now):
    if isinstance(max_markets, bool) or not isinstance(max_markets, int) or not 1 <= max_markets <= 300:
        raise ValueError("max_markets must be 1..300")
    return {
        "schema_version": 1, "frozen_at": stamp(clock()), "question": "Can free coarse prediction-market history support bounded, source-backed 2026 strategy screens?",
        "start": "2026-01-01T00:00:00Z", "end_exclusive": "2027-01-01T00:00:00Z",
        "acquisition_cutoff": stamp(clock()), "max_markets": max_markets,
        "cohort": "created and started in Jan-Oct2026; binary; advertised duration at least7days; closed and open sampled separately",
        "catalogue": {"page_limit": 200, "max_pages_per_month_and_state": 3, "months": list(range(1, 11)), "closed_states": [False, True], "order": "id ascending", "pagination": "Advance offset by actual rows, not requested limit; only an empty page confirms exhaustion; nonempty final bounded page is truncated", "technical_fallback": "For each failed closed/start-date month query, request up to3pages of closed/end-date metadata in that month. Deduplicate bymarketID and apply unchanged Jan-Octcreated/start eligibility. Preserve failure plus fallback provenance; selection always groups by actualstartmonth/status."},
        "selection": "SHA256(prediction-research-2026-v1:<market_id>), balanced month/status quota followed by hash-ranked remainder; one market per parent event; no selection by price, outcome, volume or subsequent history coverage",
        "history": {"bucket_seconds": BUCKET_SECONDS, "both_outcomes": True, "max_pages_per_asset": 20, "normal_points": "resolution_seconds>0; all0-width points isolated, never assumed tradable or true settlement timestamp", "missing": "No interpolation or forward fill", "minimum_screening_coverage": "16normal points spanning7days"},
        "requests": {"max_requests": 1500, "parallel_workers": 4, "max_attempts": 3, "timeout_seconds": 20, "maximum_response_bytes": MAX_RESPONSE},
        "limitations": ["Retrospectively discovered, bounded catalogue: not a point-in-time investable universe or complete venue archive.", "Metadata, market rules and advertised dates may have changed since trading.", "Coarse prices have no historical bid/ask spreads, depth, executable sizes or queue positions.", "Resolution metadata can be missing; terminal price points do not establish exact settlement availability.", "Closed/open strata and one-contract-per-event selection define a research sample, not market-cap or turnover weights.", "The ETF holdout is neither opened nor modified; this independent dataset contains only2026 observations."],
        "sources": SOURCES,
    }


def ingest(root, *, max_markets=240, transport=None, clock=now, progress=None):
    """Download a new immutable dataset; return its manifest and absolute path."""
    root = Path(root).resolve()
    specification = acquisition_spec(max_markets, clock)
    dataset_id = clock().strftime("polymarket-%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
    directory = root / "cache" / "prediction-research" / dataset_id
    directory.mkdir(parents=True, exist_ok=False)
    spec_hash = write_json(directory / "acquisition-spec.json", specification)
    with (directory / "importer-source.py").open("xb") as handle:
        handle.write(Path(__file__).read_bytes())
    client = ArchiveClient(directory, transport=transport, clock=clock)
    cutoff = min(epoch(specification["acquisition_cutoff"]), CEILING - 1)
    markets, catalogues, failures = {}, [], []
    for month in range(1, 11):
        start = datetime(2026, month, 1, tzinfo=UTC)
        end = datetime(2026, month + 1, 1, tzinfo=UTC)
        for closed in (False, True):
            scope = {"month": month, "closed": closed, "pages": 0, "rows": 0, "bounded": False, "request_numbers": []}
            seen = set()
            offset = 0
            for page in range(3):
                try:
                    payload, record = client.get(GAMMA + "/markets", {"closed": str(closed).lower(), "start_date_min": stamp(start), "start_date_max": stamp(end), "limit": 200, "offset": offset, "order": "id", "ascending": "true"})
                    if not isinstance(payload, list):
                        raise ValueError("Gamma catalogue response must be a list")
                    scope["request_numbers"].append(record["request_number"])
                    scope["pages"] += 1
                    scope["rows"] += len(payload)
                    offset += len(payload)
                    new_ids = {str(m.get("id")) for m in payload} - seen
                    if payload and not new_ids:
                        raise ValueError("Catalogue pagination repeated an entire page")
                    seen.update(new_ids)
                    for market in payload:
                        ts = epoch(market.get("startDate"))
                        if ts is None or not int(start.timestamp()) <= ts < int(end.timestamp()) or bool(market.get("closed")) != closed:
                            scope["out_of_stratum_rows"] = scope.get("out_of_stratum_rows", 0) + 1
                            continue
                        markets[str(market["id"])] = market
                    if not payload:
                        break
                    if page == 2:
                        scope["bounded"] = True
                except Exception as exc:
                    scope["error"] = str(exc)
                    failures.append({"stage": "catalogue", "month": month, "closed": closed, "error": str(exc)})
                    break
            catalogues.append(scope)
            if progress:
                progress({"phase": "catalogue", "month": month, "closed": closed, "unique_markets": len(markets)})
    # The public service can fail particular closed/start-date combinations while
    # serving the end-date equivalent. This fallback is frozen before any fetch;
    # it adds metadata only and retains the original scope failure transparently.
    for failed_scope in list(catalogues):
        if not failed_scope["closed"] or "error" not in failed_scope:
            continue
        month = failed_scope["month"]
        start, end = datetime(2026, month, 1, tzinfo=UTC), datetime(2026, month + 1, 1, tzinfo=UTC)
        scope = {"month": month, "closed": True, "date_field": "endDate", "fallback_for_failed_start_date_query": True,
                 "pages": 0, "rows": 0, "bounded": False, "request_numbers": []}
        seen, offset = set(), 0
        for page in range(3):
            try:
                payload, record = client.get(GAMMA + "/markets", {"closed": "true", "end_date_min": stamp(start), "end_date_max": stamp(end), "limit": 200, "offset": offset, "order": "id", "ascending": "true"})
                if not isinstance(payload, list):
                    raise ValueError("Gamma fallback catalogue response must be a list")
                scope["request_numbers"].append(record["request_number"])
                scope["pages"] += 1
                scope["rows"] += len(payload)
                offset += len(payload)
                new_ids = {str(m.get("id")) for m in payload} - seen
                if payload and not new_ids:
                    raise ValueError("Fallback catalogue pagination repeated an entire page")
                seen.update(new_ids)
                for market in payload:
                    ts = epoch(market.get("endDate"))
                    if ts is None or not int(start.timestamp()) <= ts < int(end.timestamp()) or not bool(market.get("closed")):
                        scope["out_of_stratum_rows"] = scope.get("out_of_stratum_rows", 0) + 1
                        continue
                    markets[str(market["id"])] = market
                if not payload:
                    break
                if page == 2:
                    scope["bounded"] = True
            except Exception as exc:
                scope["error"] = str(exc)
                failures.append({"stage": "catalogue_end_date_fallback", "month": month, "error": str(exc)})
                break
        catalogues.append(scope)
        if progress:
            progress({"phase": "catalogue_fallback", "month": month, "unique_markets": len(markets)})
    selected, rejections = select_markets(list(markets.values()), max_markets)
    write_json(directory / "catalogue.json", {"markets": list(markets.values()), "strata": catalogues, "eligibility_rejections": rejections})
    write_json(directory / "selection.json", {"selected_market_ids": [str(m["id"]) for m in selected], "selection_frozen_at": stamp(clock()), "prices_not_yet_fetched": True})

    def retrieve(market):
        start = epoch(market["startDate"])
        item = {"market_id": str(market["id"]), "event_id": event_id(market), "question": market.get("question"),
                "slug": market.get("slug"), "protocol_version": market.get("version"), "condition_id": market["conditionId"],
                "start_date": market.get("startDate"), "created_at": market.get("createdAt"), "end_date": market.get("endDate"),
                "closed_time": market.get("closedTime"), "closed": bool(market.get("closed")), "resolution_status": market.get("umaResolutionStatus"),
                "category": market.get("category"), "tags": market.get("tags", []), "resolution_source": market.get("resolutionSource"),
                "gamma_outcome_prices": market.get("outcomePrices"), "umaResolutionStatus": market.get("umaResolutionStatus"),
                "rules": market.get("description"), "fees_enabled": market.get("feesEnabled"), "current_fee_schedule": market.get("feeSchedule"),
                "outcomes": [], "resolution": None, "provenance": []}
        names = json_array(market["outcomes"])
        for idx, token in enumerate(asset_ids(market)):
            outcome = {"name": str(names[idx]), "index": idx, "asset_id": token, "history": [], "special_points": [], "coverage": {}, "request_numbers": []}
            try:
                rows, refs = client.history(token)
                history, special, coverage = normalize_history(rows, until=cutoff, first_allowed=start)
                outcome.update(history=history, special_points=special, coverage=coverage, request_numbers=refs)
                item["provenance"].extend(refs)
            except Exception as exc:
                outcome["error"] = str(exc)
            item["outcomes"].append(outcome)
        return item

    result = []
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = {executor.submit(retrieve, market): market for market in selected}
        for future in as_completed(futures):
            market = futures[future]
            try:
                result.append(future.result())
            except Exception as exc:
                failures.append({"stage": "market", "market_id": str(market["id"]), "error": str(exc)})
            if progress:
                progress({"phase": "history", "completed": len(result), "selected": len(selected), "requests": client.request_count})
    result.sort(key=lambda m: m["market_id"])
    for index in range(0, len(result), 20):
        batch = result[index:index + 20]
        try:
            payload, record = client.get(DATA + "/v2/resolutions", {"condition": ",".join(m["condition_id"] for m in batch)})
            if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
                raise ValueError("Resolution response must contain a data array")
            resolutions = {r.get("condition_id"): r for r in payload["data"]}
            for market in batch:
                market["resolution"] = resolutions.get(market["condition_id"])
                market["provenance"].append(record["request_number"])
        except Exception as exc:
            failures.append({"stage": "resolutions", "market_ids": [m["market_id"] for m in batch], "error": str(exc)})
    outcomes = [outcome for market in result for outcome in market["outcomes"]]
    timestamps = [p["timestamp"] for outcome in outcomes for p in outcome["history"]]
    summary = {
        "catalogue_markets": len(markets), "selected_markets": len(selected), "downloaded_market_records": len(result),
        "closed_markets": sum(m["closed"] for m in result), "open_markets": sum(not m["closed"] for m in result),
        "outcome_series": len(outcomes), "series_with_prices": sum(bool(o["history"]) for o in outcomes),
        "screening_usable_series": sum(o["coverage"].get("usable_for_screening", False) for o in outcomes),
        "screening_usable_markets": sum(any(o["coverage"].get("usable_for_screening", False) for o in m["outcomes"]) for m in result),
        "normal_price_observations": len(timestamps), "special_price_observations": sum(len(o["special_points"]) for o in outcomes),
        "first_timestamp": min(timestamps) if timestamps else None, "last_timestamp": max(timestamps) if timestamps else None,
        "history_errors": sum("error" in o for o in outcomes), "bounded_catalogue_strata": sum(s["bounded"] for s in catalogues),
        "failed_stages": len(failures), "request_attempts": client.request_count,
        "resolution_records": sum(m["resolution"] is not None for m in result),
        "resolution_records_with_payouts_and_time": sum(bool(m["resolution"] and m["resolution"].get("payouts") is not None and m["resolution"].get("resolved_at")) for m in result),
        "market_counts_by_start_month_and_status": dict(sorted(Counter(str(m["start_date"])[:7] + (" closed" if m["closed"] else " open") for m in result).items())),
    }
    dataset = {"schema_version": 1, "dataset_id": dataset_id, "acquired_at": stamp(clock()), "spec_sha256": spec_hash,
               "summary": summary, "limitations": specification["limitations"], "markets": result}
    write_json(directory / "dataset.json", dataset)
    write_json(directory / "requests.json", sorted(client.requests, key=lambda row: row["request_number"]))
    write_json(directory / "failures.json", failures)
    files = [{"path": str(path.relative_to(directory)), "sha256": digest(path.read_bytes()), "bytes": path.stat().st_size}
             for path in sorted(directory.rglob("*")) if path.is_file()]
    manifest = {"schema_version": 1, "dataset_id": dataset_id, "completed_at": stamp(clock()),
                "status": "partial" if failures or summary["history_errors"] else "complete", "spec_sha256": spec_hash,
                "dataset_sha256": digest((directory / "dataset.json").read_bytes()), "summary": summary, "files": files}
    write_json(directory / "manifest.json", manifest)
    return dict(manifest, path=str(directory))


def load_dataset(root, dataset_id=None, *, verify=True):
    """Read an immutable completed/partial acquisition; optionally verify every file."""
    base = Path(root).resolve() / "cache" / "prediction-research"
    if base.resolve() != base:
        raise ValueError("Prediction cache path must not traverse symlinks")
    if dataset_id is None:
        candidates = sorted(base.glob("polymarket-*/manifest.json"))
        if not candidates:
            raise FileNotFoundError("No prediction research dataset has been acquired")
        directory = candidates[-1].parent
    else:
        if not re.fullmatch(r"polymarket-[0-9]{8}T[0-9]{6}-[a-f0-9]{8}", str(dataset_id)):
            raise ValueError("Invalid prediction dataset identifier")
        directory = base / dataset_id
    if directory.resolve().parent != base or directory.is_symlink():
        raise ValueError("Prediction dataset directory escapes cache")
    manifest = json.loads((directory / "manifest.json").read_text())
    if manifest.get("dataset_id") != directory.name:
        raise ValueError("Prediction manifest identity does not match directory")
    if verify:
        mandatory = {"acquisition-spec.json", "selection.json", "catalogue.json", "requests.json", "failures.json", "importer-source.py", "dataset.json"}
        paths = [record["path"] for record in manifest["files"]]
        if len(set(paths)) != len(paths) or not mandatory.issubset(paths):
            raise ValueError("Prediction manifest is missing required provenance or has duplicate paths")
        for record in manifest["files"]:
            relative = Path(record["path"])
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError("Noncanonical prediction manifest path")
            target = (directory / record["path"]).resolve()
            if directory.resolve() not in target.parents:
                raise ValueError("Manifest path escapes dataset")
            raw = target.read_bytes()
            if len(raw) != record["bytes"] or digest(raw) != record["sha256"]:
                raise ValueError("Prediction dataset hash mismatch: " + record["path"])
        spec_hash = digest((directory / "acquisition-spec.json").read_bytes())
        if spec_hash != manifest.get("spec_sha256"):
            raise ValueError("Prediction acquisition specification hash mismatch")
    raw = (directory / "dataset.json").read_bytes()
    if digest(raw) != manifest["dataset_sha256"]:
        raise ValueError("Prediction dataset hash mismatch: dataset.json")
    dataset = json.loads(raw)
    if dataset.get("dataset_id") != directory.name or dataset.get("spec_sha256") != manifest.get("spec_sha256"):
        raise ValueError("Prediction dataset identity or specification does not match manifest")
    return dataset

"""Bounded archive acquisition and immutable, conditional announcement diagnostics.

This module has no order, wallet or account interfaces. Price/depth diagnostics
are deliberately separate from the funded simulation ledger: historical news
receipt, contract metadata, fees and fill evidence are not established here.
"""
from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import fcntl
import hashlib
import json
from pathlib import Path
import re
import shutil
import uuid

POOL = "output/prediction-pendulum"
POOL_CAP = 384_000_000
RUN_RESERVE = 32_000_000
MAX_JSON = 8_000_000
DELAYS = [5, 10, 30, 60]
SHIFTS = [-1000, 0, 1000]


def encoded(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read_json(path, limit=MAX_JSON):
    path = Path(path)
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise ValueError("Symlink evidence paths are unsupported")
    with path.open("rb") as handle:
        raw = handle.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("JSON evidence exceeds limit")
    return json.loads(raw), raw


def write_json(path, value, limit=MAX_JSON):
    raw = encoded(value)
    if len(raw) > limit:
        raise ValueError("Derived artifact exceeds its byte limit")
    with Path(path).open("xb") as handle:
        handle.write(raw)
    return sha(raw)


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", value):
        raise ValueError("Invalid archive/run identifier")
    return value


def inventory(base):
    total = 0
    for p in base.rglob("*"):
        if p.is_symlink():
            raise ValueError("Archive pool contains a symlink")
        if p.is_file():
            total += p.stat().st_size
    return total


@contextmanager
def writing(root, reserve):
    base = Path(root) / POOL
    if any(p.is_symlink() for p in (base, *base.parents)):
        raise ValueError("Archive store path contains a symlink")
    base.mkdir(parents=True, exist_ok=True)
    with (base / ".writer.lock").open("a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("Another archive writer holds the pool") from exc
        if not 0 < reserve <= POOL_CAP or inventory(base) + reserve > POOL_CAP:
            raise ValueError("Archive capacity cannot reserve operation; no evidence is deleted")
        if shutil.disk_usage(base).free - reserve < 5_000_000_000:
            raise ValueError("Archive download would cross the 5GB free-space floor")
        yield base
        if inventory(base) > POOL_CAP:
            raise ValueError("Archive pool exceeded capacity; artifacts retained")


def fetch(root, bundle_id, spec):
    from . import pendulum
    identifier(bundle_id)
    if spec.get("schema") != "prediction-lab/pendulum-fetch-v1":
        raise ValueError("Unrecognized fetch specification")
    cap = spec.get("max_bytes", 256_000_000)
    if type(cap) is not int or not 1_000_000 <= cap <= 256_000_000:
        raise ValueError("Download cap must be 1–256MB")
    if len(encoded(spec)) > 500_000:
        raise ValueError("Fetch specification exceeds limit")
    mapping_evidence=spec.get('token_pair_evidence',{})
    relative=Path(mapping_evidence.get('path',''))
    if not relative.parts or relative.is_absolute() or '..' in relative.parts:
        raise ValueError('Fetch requires a pinned announcement roster for external token pairs')
    roster,roster_raw=read_json(Path(root)/relative)
    if sha(roster_raw)!=mapping_evidence.get('sha256'):
        raise ValueError('Token-pair roster checksum mismatch')
    expected_pairs={m['condition_id']:[m['token_yes'],m['token_no']] for e in roster['events'] for m in e['markets']}
    if expected_pairs!=spec['token_pairs']:
        raise ValueError('External token pairs differ from pinned contract roster')
    with writing(root, cap + 1_000_000) as base:
        destination = base / "bundles" / bundle_id
        destination.parent.mkdir(exist_ok=True)
        if destination.exists():
            raise ValueError("Archive bundle already exists; choose a new identifier")
        result = pendulum.download_bundle(destination, spec["hours"], spec["categories"],
            token_pairs=spec["token_pairs"], token_pair_evidence=mapping_evidence, max_bytes=cap)
        write_json(destination / "fetch-spec.json", spec, 500_000)
        write_json(destination / 'token-pair-roster.json',roster,500_000)
        return {"bundle_id": bundle_id, "output": str(destination), "result": result,
                "real_orders": 0, "paid_services": False}


def utc_ms(value):
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        raise ValueError("Release timestamp requires a timezone")
    return int(stamp.timestamp() * 1000)


def number(value):
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError("Invalid decimal") from exc
    if not result.is_finite():
        raise ValueError("Non-finite decimal")
    return result


def validate_spec(spec):
    if spec.get("schema") != "prediction-lab/pendulum-delay-spec-v1":
        raise ValueError("Unrecognized delay specification")
    if spec.get("delays_seconds") != DELAYS or spec.get("clock_shifts_ms") != SHIFTS:
        raise ValueError("This pilot requires fixed 5/10/30/60s delays and -1/0/+1s clock scenarios")
    if spec.get("quantities") != ["10", "100"] or spec.get("friction_per_share") != ["0", "0.005", "0.02"]:
        raise ValueError("This pilot requires its frozen size/friction scenarios")
    if spec.get("max_quote_age_ms") != 60_000:
        raise ValueError("This pilot requires a 60-second quote-age ceiling")
    events = spec.get("events")
    if not isinstance(events, list) or not 1 <= len(events) <= 5:
        raise ValueError("Expected one to five historical events")
    ids, conditions, tokens = set(), set(), set()
    for event in events:
        if event["id"] in ids:
            raise ValueError("Duplicate announcement identity")
        ids.add(event["id"])
        utc_ms(event["release_utc"])
        if event.get("time_basis") != "publisher_declared_historical":
            raise ValueError("Historical release times must not masquerade as live receipts")
        if not event.get("source_url", "").startswith("https://") or not event.get("source_evidence"):
            raise ValueError("Announcement requires primary source and pinned evidence")
        markets = event.get("markets")
        if not isinstance(markets, list) or not 1 <= len(markets) <= 40:
            raise ValueError("Event requires a bounded contract roster")
        for market in markets:
            condition = market["condition_id"]
            if not re.fullmatch(r"0x[0-9a-f]{64}", condition) or condition in conditions:
                raise ValueError("Invalid or duplicate condition identity")
            conditions.add(condition)
            if market.get("outcome_implied_by_release") not in ("YES", "NO", None):
                raise ValueError("Unsupported release-implied outcome")
            for key in ("token_yes", "token_no"):
                token = market[key]
                if not isinstance(token, str) or not token.isdigit() or not 0 <= int(token) < 2**256 or token in tokens:
                    raise ValueError("Invalid or duplicate token identity")
                tokens.add(token)
    return spec


def walk_asks(state, quantity):
    """Consume displayed depth in a single independent scenario, not a fill claim."""
    if not state.get("depth_valid") or not state.get("quote_valid"):
        return {"status": "unavailable", "reasons": state.get("reasons", ["no_valid_depth"])}
    requested = number(quantity)
    if not 0 < requested <= 1_000_000:
        raise ValueError('Displayed-depth quantity must be positive and bounded')
    levels = []
    seen = set()
    for price, size in state.get("asks") or []:
        price, size = number(price), number(size)
        if not 0 < price <= 1 or size < 0 or price in seen:
            raise ValueError("Invalid displayed ask depth")
        seen.add(price)
        if size:
            levels.append((price, size))
    bids = [(number(p),number(q)) for p,q in state.get('bids') or [] if number(q)>0]
    if not levels or not bids or min(p for p,q in levels)!=number(state.get('best_ask')) or max(p for p,q in bids)!=number(state.get('best_bid')):
        raise ValueError('Displayed depth and best quote disagree')
    if not 0 <= number(state['best_bid']) < number(state['best_ask']) <= 1:
        raise ValueError('Displayed depth is locked, crossed or invalid')
    remaining, cost = requested, Decimal(0)
    for price, size in sorted(levels):
        taken = min(remaining, size)
        cost += taken * price
        remaining -= taken
        if remaining == 0:
            break
    observed = requested - remaining
    return {"status": "complete_displayed_depth" if remaining == 0 else "partial_displayed_depth",
            "requested_shares": str(requested), "displayed_shares": str(observed),
            "unavailable_shares": str(remaining), "gross_cost": str(cost),
            "vwap": str(cost / observed) if observed else None,
            "actual_fill": False}


def evaluate(spec, events, replay_cutoffs):
    validate_spec(spec)
    rows = []
    for announcement in spec["events"]:
        release = utc_ms(announcement["release_utc"])
        tokens = [m[k] for m in announcement["markets"] for k in ("token_yes", "token_no")]
        cutoffs = sorted({release + shift + delay * 1000 for shift in SHIFTS for delay in [-5, *DELAYS, 300]})
        # Restrict the replay to this event's tokens before evaluating its clocks.
        selected = [e for e in events if e["token_id"] in tokens]
        states = {x["cutoff_ms"]: x["tokens"] for x in replay_cutoffs(selected, cutoffs,
                    token_ids=tokens, max_quote_age_ms=spec["max_quote_age_ms"])}
        for shift in SHIFTS:
            for delay in [-5, *DELAYS, 300]:
                cutoff = release + shift + delay * 1000
                for market in announcement["markets"]:
                    for outcome, key in (("YES", "token_yes"), ("NO", "token_no")):
                        token = market[key]
                        state = states.get(cutoff, {}).get(token, {})
                        quote_valid = bool(state.get("quote_valid"))
                        if state.get("market_id") not in (None, market["condition_id"]):
                            raise ValueError("Replayed market differs from frozen contract identity")
                        implied = market.get("outcome_implied_by_release") == outcome
                        bid, ask = state.get("best_bid"), state.get("best_ask")
                        if quote_valid and (bid is None or ask is None or not 0 <= number(bid) < number(ask) <= 1):
                            raise ValueError("Valid quote has invalid price bounds")
                        if quote_valid and (type(state.get('quote_received_ms')) is not int or
                                not 0 <= cutoff-state['quote_received_ms']-1 < spec['max_quote_age_ms']):
                            raise ValueError('Valid quote has future or stale availability')
                        row = {"event_id": announcement["id"], "market_id": market["market_id"],
                            "condition_id": market["condition_id"], "question": market["question"],
                            "outcome": outcome, "token_id": token, "delay_seconds": delay,
                            "clock_shift_ms": shift, "cutoff_ms": cutoff,
                            "time_basis": "publisher_declared_historical",
                            "classification": "conditional_recorded_quote_diagnostic",
                            "observed_best_bid":bid,"observed_best_ask":ask,
                            "best_bid": bid if quote_valid else None, "best_ask": ask if quote_valid else None,
                            "quote_valid": quote_valid, "depth_valid": bool(state.get("depth_valid")),
                            "quote_age_ms": state.get("quote_age_ms"),
                            "quote_received_ms": state.get("quote_received_ms"),
                            "source_witness": state.get("source_witness"),
                            "initial_snapshot_received_ms": state.get("initial_snapshot_received_ms"),
                            "coverage_verified": False,
                            "quote_failure":state.get('quote_failure'),"depth_failure":state.get('depth_failure'),
                            "reasons": state.get("reasons") or (["no_recorded_quote"] if not quote_valid else []),
                            "release_implies_this_outcome": implied,
                            "historical_fee_status": market.get("historical_fee_status", "unknown"),
                            "historical_rule_status": market.get("historical_rule_status", "unknown"),
                            "historical_tick_min_status": market.get("historical_tick_min_status", "unknown"),
                            "conditional_gross_discount_per_share": None,
                            "net_profit": None, "executable_edge_verified": False, "depth_scenarios": []}
                        if implied and delay in DELAYS and quote_valid and number(ask) > 0:
                            row["conditional_gross_discount_per_share"] = str(1 - number(ask))
                            for quantity in spec["quantities"]:
                                scenario = walk_asks(state, quantity)
                                if scenario.get("displayed_shares") and number(scenario["displayed_shares"]) > 0:
                                    q = number(scenario["displayed_shares"])
                                    gross = q - number(scenario["gross_cost"])
                                    scenario["conditional_gross_payoff_less_cost"] = str(gross)
                                    scenario["friction_sensitivity"] = [
                                        {"assumed_cost_per_share": c, "conditional_margin": str(gross - q * number(c))}
                                        for c in spec["friction_per_share"]]
                                row["depth_scenarios"].append(scenario)
                        rows.append(row)
    nominal = [r for r in rows if r["clock_shift_ms"] == 0 and r["delay_seconds"] in DELAYS]
    summary = []
    for event in spec["events"]:
        for delay in DELAYS:
            subset = [r for r in nominal if r["event_id"] == event["id"] and r["delay_seconds"] == delay]
            selected = [r for r in subset if r["release_implies_this_outcome"]]
            discounts = [number(r["conditional_gross_discount_per_share"]) for r in selected
                         if r["conditional_gross_discount_per_share"] is not None]
            summary.append({"event_id": event["id"], "delay_seconds": delay,
                "token_observations": len(subset), "valid_quotes": sum(r["quote_valid"] for r in subset),
                "valid_depth": sum(r["depth_valid"] for r in subset),
                "implied_winning_token_quotes": sum(r["quote_valid"] for r in selected),
                "positive_gross_discount_quotes": sum(d > 0 for d in discounts),
                "max_conditional_gross_discount": str(max(discounts)) if discounts else None,
                "verified_net_profit": None, "verified_executable_edges": 0})
    return {"rows": rows, "summary": summary, "actual_fills": 0, "real_orders": 0,
            "profitability_established": False, "paper_eligible": False,
            "independent_announcements": len(spec["events"]),
            "limitations": ["Quotes and displayed depth are conditional on the captured feed, not guaranteed fills.",
                "Official historical publication times are not our first receipt or global-first timestamps.",
                "Clock shifts are assumed sensitivities, not a measured clock-error bound.",
                "Missing historical fee/rule/minimum-size and gap evidence prevents verified net-profit claims.",
                "Contract observations within an announcement are correlated; they are not independent events.",
                "Each size/delay is a separate counterfactual; liquidity is not shared between scenarios.",
                "Gross payoff discounts assume the release-implied outcome ultimately pays one dollar; redemption timing and capital lockup are not modeled."]}


def analyze(root, bundle_id, spec):
    from . import pendulum
    validate_spec(spec)
    spec=json.loads(encoded(spec))
    identifier(bundle_id)
    bundle = Path(root) / POOL / "bundles" / bundle_id
    descriptor, raw = read_json(bundle / "bundle.json")
    with writing(root, RUN_RESERVE) as base:
        run_id = "pendulum-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        folder = base / "runs" / run_id
        (folder / "source").mkdir(parents=True)
        artifacts = {"spec.json": write_json(folder / "spec.json", spec),
                     "bundle.json": write_json(folder / "bundle.json", descriptor)}
        for name in ("pendulum.py", "pendulum_study.py"):
            source = (Path(__file__).parent / name).read_bytes()
            (folder / "source" / name).write_bytes(source)
            artifacts["source/" + name] = sha(source)
        try:
            evidence = list(spec.get('evidence', []))
            for event in spec['events']:
                evidence.extend(event['source_evidence'])
            if not evidence or len(evidence) > 40:
                raise ValueError('Expected bounded, pinned primary-source evidence')
            (folder/'evidence').mkdir()
            for item in evidence:
                relative=Path(item['path'])
                if relative.is_absolute() or '..' in relative.parts or not re.fullmatch(r'[0-9a-f]{64}',item['sha256']):
                    raise ValueError('Invalid source-evidence reference')
                source_path=Path(root)/relative
                if any(p.is_symlink() for p in (source_path,*source_path.parents)):
                    raise ValueError('Symlink source-evidence reference')
                with source_path.open('rb') as handle:
                    raw_source=handle.read(2_000_001)
                if len(raw_source)>2_000_000 or sha(raw_source)!=item['sha256']:
                    raise ValueError('Primary source evidence hash/size mismatch: '+str(relative))
                name='evidence/'+item['sha256']+'.bin'
                if name not in artifacts:
                    with (folder/name).open('xb') as handle:handle.write(raw_source)
                    artifacts[name]=sha(raw_source)
                if sum((folder/name).stat().st_size for name in artifacts)>7_000_000:
                    raise ValueError('Frozen source/evidence reservation exhausted')
            market_ids = [m["condition_id"] for e in spec["events"] for m in e["markets"]]
            loaded = pendulum.load_bundle_events(bundle, market_ids=market_ids)
            result = evaluate(spec, loaded["events"], pendulum.replay_cutoffs)
            result["archive_quality"] = loaded["quality"]
            result["imported_records"] = len(loaded["events"])
            result['unbound_publisher_audit_hours']=[h['hour'] for h in loaded['quality']['hours']
                if h.get('publisher_verification',{}).get('generation_matches') is False]
            result['publisher_audit_caveat']='An audit for another generation does not validate the selected manifest. File checks and conditional replay checks are separate from whole-feed completeness.'
            for name in ("pendulum.py", "pendulum_study.py"):
                if sha((Path(__file__).parent / name).read_bytes()) != artifacts["source/" + name]:
                    raise ValueError("Implementation changed during analysis")
            if sha((bundle / "bundle.json").read_bytes()) != sha(raw):
                raise ValueError("Bundle descriptor changed during analysis")
            status = "completed"
        except Exception as exc:
            status = "failed"
            result = {"error": str(exc), "actual_fills": 0, "real_orders": 0, "profitability_established": False}
        report = {"schema": "prediction-lab/pendulum-delay-run-v1", "run_id": run_id,
                  "bundle_id": bundle_id, "status": status, "classification": "retrospective_conditional_diagnostics",
                  "created_at": datetime.now(timezone.utc).isoformat(), "result": result,
                  "paid_services": False, "real_orders": 0}
        if inventory(folder)+len(encoded(report))+100_000>RUN_RESERVE:
            status='failed'
            result={'error':'Cumulative derived-run reservation exhausted','real_orders':0,'profitability_established':False}
            report.update(status=status,result=result)
        artifacts["report.json"] = write_json(folder / "report.json", report, 24_000_000)
        write_json(folder / "manifest.json", {"schema": "prediction-lab/pendulum-run-manifest-v1",
                   "run_id": run_id, "artifacts": artifacts})
        return {"run_id": run_id, "status": status, "output": str(folder),
                "summary": result.get("summary"), "imported_records": result.get("imported_records"),
                "error": result.get("error"), "real_orders": 0, "profitability_established": False}


def inspect(root, run_id):
    folder = Path(root) / POOL / "runs" / identifier(run_id)
    manifest, _ = read_json(folder / "manifest.json")
    if manifest.get("run_id") != run_id or manifest.get("schema") != "prediction-lab/pendulum-run-manifest-v1":
        raise ValueError("Run manifest identity mismatch")
    required = {"spec.json", "bundle.json", "source/pendulum.py", "source/pendulum_study.py", "report.json"}
    names=set(manifest.get("artifacts", {}))
    if not required.issubset(names) or any(not re.fullmatch(r'evidence/[0-9a-f]{64}\.bin',n) for n in names-required):
        raise ValueError("Run artifact roster mismatch")
    for name, expected in manifest["artifacts"].items():
        path = folder / name
        if any(p.is_symlink() for p in (path, *path.parents)):
            raise ValueError("Symlink run artifact")
        with path.open("rb") as handle:
            raw = handle.read(24_000_001)
        if len(raw) > 24_000_000 or sha(raw) != expected:
            raise ValueError("Run artifact hash mismatch: " + name)
    report, _ = read_json(folder / "report.json", 24_000_000)
    if report.get("run_id") != run_id:
        raise ValueError("Run report identity mismatch")
    return {**report, "artifact_integrity": "verified"}


def reproduce(root, run_id):
    """Same-code offline reproduction; never execute downloaded or frozen code."""
    from . import pendulum
    report=inspect(root,run_id)
    if report.get('status')!='completed':
        raise ValueError('Failed runs are retained and cannot be labelled reproduced')
    folder=Path(root)/POOL/'runs'/run_id
    for name in ('pendulum.py','pendulum_study.py'):
        if (folder/'source'/name).read_bytes()!=(Path(__file__).parent/name).read_bytes():
            raise ValueError('Implementation changed; use a separately identified new run')
    spec,_=read_json(folder/'spec.json')
    pinned,_=read_json(folder/'bundle.json')
    bundle=Path(root)/POOL/'bundles'/identifier(report['bundle_id'])
    current,_=read_json(bundle/'bundle.json')
    if encoded(current)!=encoded(pinned):
        raise ValueError('Archive bundle descriptor changed')
    loaded=pendulum.load_bundle_events(bundle,market_ids=[m['condition_id'] for e in spec['events'] for m in e['markets']])
    result=evaluate(spec,loaded['events'],pendulum.replay_cutoffs)
    result['archive_quality']=loaded['quality']
    result['imported_records']=len(loaded['events'])
    result['unbound_publisher_audit_hours']=[h['hour'] for h in loaded['quality']['hours']
        if h.get('publisher_verification',{}).get('generation_matches') is False]
    result['publisher_audit_caveat']='An audit for another generation does not validate the selected manifest. File checks and conditional replay checks are separate from whole-feed completeness.'
    return {'run_id':run_id,'reproduced':encoded(result)==encoded(report['result']),
            'result_sha256':sha(encoded(result)),'expected_sha256':sha(encoded(report['result'])),
            'real_orders':0,'independent_validation':False,'classification':'same-code deterministic reproduction'}

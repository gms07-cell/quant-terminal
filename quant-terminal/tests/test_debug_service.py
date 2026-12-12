"""Fault injection stays in isolated app roots; no live service/state mutation."""
from pathlib import Path
import sys
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from terminal.service import Application


def test_background_recovers_from_initial_failure_without_starving_other_workers(tmp_path, monkeypatch):
    app = Application(tmp_path)
    calls = {name: 0 for name in ('execution', 'leases', 'paper', 'alerts')}
    def execution():
        calls['execution'] += 1
        if calls['execution'] == 1:
            raise OSError('Injected transient process inspection error')
    def tick(name):
        calls[name] += 1
    monkeypatch.setattr(app, 'recover_runs', execution)
    monkeypatch.setattr(app.store, 'recover', lambda: tick('leases'))
    monkeypatch.setattr(app.paper, 'tick', lambda: tick('paper'))
    monkeypatch.setattr(app.market_tools, 'evaluate', lambda: tick('alerts'))
    monkeypatch.setattr(app.stop, 'wait', lambda delay: calls['execution'] >= 2)
    app.background()
    assert calls == {'execution': 2, 'leases': 2, 'paper': 2, 'alerts': 2}
    assert app.worker_health['execution']['error'] is None
    assert app.worker_health['execution']['last_success']
    assert app.worker_health['execution']['failures'] == 1


def test_background_failures_are_reported_without_stopping_other_work(tmp_path, monkeypatch):
    app = Application(tmp_path)
    monkeypatch.setattr(app, 'recover_runs', lambda: None)
    monkeypatch.setattr(app.store, 'recover', lambda: None)
    def fail(): raise ValueError('Paper worker fixture failure')
    monkeypatch.setattr(app.paper, 'tick', fail)
    monkeypatch.setattr(app.market_tools, 'evaluate', lambda: None)
    monkeypatch.setattr(app.stop, 'wait', lambda delay: True)
    app.background()
    assert app.worker_health['paper']['status'] == 'failed'
    assert app.worker_health['alerts']['status'] == 'ok'
    assert 'Paper worker fixture failure' in app.worker_health['paper']['error']

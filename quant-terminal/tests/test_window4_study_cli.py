"""Provenance and CLI gates for the isolated fallback and prospective screen."""
import copy
from pathlib import Path
from types import SimpleNamespace

import pytest

from terminal.prediction_lab import cli, window3_study, window4_study
from terminal.prediction_lab.event_experiments import NEWS
from terminal.prediction_lab.window4_capture import CAPTURE_SPEC
from terminal.prediction_lab.window4_replay import BOOK_POLICY


def test_fallback_freezes_parent_code_and_detects_parent_tampering(tmp_path, monkeypatch):
    module = tmp_path / 'modules'
    module.mkdir()
    for name in window4_study.ANALYSIS:
        (module / name).write_bytes(('original:' + name).encode())
    monkeypatch.setattr(window4_study, '__file__', str(module / 'window4_study.py'))
    artifact = tmp_path / 'artifact'
    window4_study.freeze(artifact, window4_study.ANALYSIS)
    assert set(window3_study.ANALYSIS) <= set(window4_study.ANALYSIS)
    window4_study.source_unchanged(artifact, window4_study.ANALYSIS)
    (module / 'window3_sources.py').write_bytes(b'changed after capture')
    with pytest.raises(ValueError, match='Source changed'):
        window4_study.source_unchanged(artifact, window4_study.ANALYSIS)


def test_fallback_rejects_unregistered_duration_and_economic_changes():
    spec = {'schema': 'prediction-lab/announcement-window-study-v4',
            'capture': copy.deepcopy(CAPTURE_SPEC), 'news': copy.deepcopy(NEWS),
            'book_policy': copy.deepcopy(BOOK_POLICY), 'real_orders': 0, 'paid_services': False}
    assert window4_study.validate_spec(spec) == spec
    for mutate in (lambda s: s['capture'].update(absolute_seconds=99999),
                   lambda s: s['news'].update(quantity='10000'),
                   lambda s: s.update(real_orders=1)):
        changed = copy.deepcopy(spec)
        mutate(changed)
        with pytest.raises(ValueError, match='frozen'):
            window4_study.validate_spec(changed)


@pytest.mark.parametrize('operation', ['inspect', 'reproduce'])
def test_forward_review_cannot_replace_news_binding(tmp_path, operation):
    args = SimpleNamespace(lab_action='campaign2', campaign_action=operation,
                           id='unstarted', spec=None, news_run_id='different-event')
    with pytest.raises(ValueError, match='original frozen inputs'):
        cli.dispatch(tmp_path, args)
    assert not list(tmp_path.iterdir())


def test_forward_run_requires_frozen_spec_without_writing(tmp_path):
    args = SimpleNamespace(lab_action='campaign2', campaign_action='run',
                           id='unstarted', spec=None, news_run_id=None)
    with pytest.raises(ValueError, match='prospectively frozen'):
        cli.dispatch(tmp_path, args)
    assert not list(tmp_path.iterdir())

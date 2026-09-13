from __future__ import annotations

import pytest
from types import SimpleNamespace

from alpha_operator_framework.platform.platform_simulator import BrainPlatformSimulator


class _SessionManager:
    def hydrate(self, _session) -> None:
        pass


class _Response:
    status_code = 200
    text = "failure"
    headers: dict[str, str] = {}

    def raise_for_status(self):
        pass

    def json(self):
        return {"status": "FAILED", "error": {"code": "INVALID_SIMULATION", "message": "expression rejected"}}


class _Session:
    def get(self, _url, timeout: int):
        return _Response()


def test_poll_batch_preserves_platform_failure_details() -> None:
    simulator = BrainPlatformSimulator(client=SimpleNamespace(session=_Session()))
    simulator.session = _Session()
    simulator.ensure_authenticated = lambda: None

    with pytest.raises(RuntimeError, match=r"status=FAILED.*code=INVALID_SIMULATION.*expression rejected"):
        simulator.poll_batch("/simulations/123")


def test_simulate_batch_preserves_eight_task_shards_and_truncation():
    simulator = BrainPlatformSimulator(client=SimpleNamespace(session=_Session()))
    calls = []
    def submit(tasks, settings):
        calls.append((len(tasks), dict(settings)))
        return "/simulations/test"
    simulator.submit_batch = submit
    simulator.poll_batch = lambda *args, **kwargs: []
    simulator.simulate_batch([{"expression": "rank(x)"}] * 8, {"truncation": 0.03})
    assert [(n, s["truncation"]) for n, s in calls] == [(8, 0.03)]

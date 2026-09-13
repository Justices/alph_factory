"""Network recovery tests use fake responses and never consume platform quota."""

import asyncio
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from types import SimpleNamespace

import pytest
import requests

from cnhkmcp import transport
from cnhkmcp.session_manager import make_managed_client
from alpha_operator_framework.database import AlphaDatabase
from alpha_operator_framework.platform.platform_simulator import BrainPlatformSimulator
from alpha_operator_framework.platform.simulation_tracker import SimulationTracker
from alpha_operator_framework.application.research_worker import ResearchBatchWorker


class Pacer:
    def __init__(self):
        self.starts = 0
        self.delays = []

    def acquire(self, **kwargs):
        self.starts += 1

    def defer(self, seconds):
        self.delays.append(seconds)


def response(status=200, headers=None):
    result = requests.Response()
    result.status_code = status
    result.headers.update(headers or {})
    result._content = b'{}'
    result._content_consumed = True
    return result


@pytest.mark.parametrize("value", [None, "bad", "nan", "inf", "-1"])
def test_retry_after_rejects_invalid_or_negative_values(value):
    assert transport.retry_after_seconds(value) == 0


def test_retry_after_supports_seconds_and_http_date():
    assert transport.retry_after_seconds("17.5") == 17.5
    future = datetime.now(timezone.utc) + timedelta(seconds=60)
    assert 58 <= transport.retry_after_seconds(format_datetime(future)) <= 60


def test_read_retries_throttle_with_server_wait_and_default_timeout():
    pacer = Pacer()
    responses = iter([response(429, {"Retry-After": "40"}), response()])
    seen = []

    def send(request, **kwargs):
        seen.append(kwargs)
        return next(responses)

    request = requests.Request("GET", "https://api.worldquantbrain.com/alphas/x").prepare()
    assert transport.send_with_policy(send, request, pacer=pacer).status_code == 200
    assert pacer.starts == 2
    assert pacer.delays[0] >= 40
    assert seen[0]["timeout"] == (10, 30)


def test_read_retries_are_bounded_and_keep_final_error_headers():
    pacer = Pacer()
    request = requests.Request("GET", "https://api.worldquantbrain.com/alphas/x").prepare()
    result = transport.send_with_policy(lambda *a, **k: response(503, {"Retry-After": "12"}), request, pacer=pacer)
    assert pacer.starts == 3
    with pytest.raises(requests.HTTPError) as caught:
        result.raise_for_status()
    assert caught.value.response.headers["Retry-After"] == "12"


@pytest.mark.parametrize("error", [requests.ReadTimeout(), requests.ConnectionError()])
def test_submission_transport_failure_never_reposts(error):
    pacer = Pacer()
    request = requests.Request("POST", "https://api.worldquantbrain.com/simulations").prepare()

    def send(*args, **kwargs):
        assert kwargs["allow_redirects"] is False
        raise error

    with pytest.raises(transport.SubmissionUncertainError):
        transport.send_with_policy(send, request, pacer=pacer)
    assert pacer.starts == 1


def test_submission_throttle_is_returned_to_durable_queue():
    pacer = Pacer()
    request = requests.Request("POST", "https://api.worldquantbrain.com/simulations").prepare()
    result = transport.send_with_policy(lambda *a, **k: response(429, {"Retry-After": "80"}), request, pacer=pacer)
    assert result.status_code == 429
    assert pacer.starts == 1
    assert pacer.delays[0] >= 80


def test_long_server_wait_is_returned_instead_of_blocking_read_indefinitely():
    pacer = Pacer()
    request = requests.Request("GET", "https://api.worldquantbrain.com/alphas/x").prepare()
    result = transport.send_with_policy(lambda *a, **k: response(429, {"Retry-After": "3600"}), request, pacer=pacer)
    assert result.status_code == 429
    assert result.headers["Retry-After"] == "3600"
    assert pacer.starts == 1


def test_pacer_coordinates_starts_and_cooldown_without_shortening_server_wait(monkeypatch):
    clock = [100.0]
    sleeps = []
    monkeypatch.setattr(transport.time, "monotonic", lambda: clock[0])

    def sleep(seconds):
        sleeps.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(transport.time, "sleep", sleep)
    pacer = transport.RequestPacer()
    pacer.acquire()
    pacer.acquire()
    pacer.defer(30)
    pacer.acquire()
    assert sleeps == [0.5, 30]
    pacer.defer(3600)
    with pytest.raises(requests.Timeout) as caught:
        pacer.acquire(deadline=clock[0] + 90)
    assert caught.value.retry_after == 3600
    assert sleeps == [0.5, 30]


def test_read_recovers_from_transient_network_failure():
    pacer = Pacer()
    calls = []

    def send(*args, **kwargs):
        calls.append(args)
        if len(calls) == 1:
            raise requests.ConnectionError("test interruption")
        return response()

    request = requests.Request("GET", "https://api.worldquantbrain.com/alphas/x").prepare()
    assert transport.send_with_policy(send, request, pacer=pacer).status_code == 200
    assert pacer.starts == 2


def test_auth_check_network_failure_does_not_login(monkeypatch):
    logins = []

    class Manager:
        def hydrate(self, session):
            session.cookies.set("t", "test-only")

    class Vendor:
        def __init__(self):
            self.session = requests.Session()
            self.base_url = "https://api.worldquantbrain.com"

        async def authenticate(self, *args):
            logins.append(args)

    client = make_managed_client(Vendor, Manager())
    monkeypatch.setattr(client.session, "get", lambda *a, **k: response(503))
    with pytest.raises(requests.HTTPError):
        asyncio.run(client.ensure_authenticated())
    assert logins == []


def test_partial_batch_skips_completed_children_and_honors_wait(tmp_path, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr("alpha_operator_framework.platform.simulation_tracker.time.time", lambda: clock[0])
    calls = []

    def fetch(location):
        calls.append(location)
        if location == "batch":
            return {"children": ["child-a", "child-b"]}, 0
        if location == "child-a":
            return {"alpha": "alpha-a"}, 0
        return ({"status": "RUNNING"}, 40) if clock[0] == 1000 else ({"alpha": "alpha-b"}, 0)

    db = AlphaDatabase(tmp_path / "tracker.db")
    try:
        details = []
        tracker = SimulationTracker(db, submit=lambda _: "batch", fetch=fetch, detail=lambda a: details.append(a) or {"id": a})
        batch_id = tracker.submit([{"expression": "rank(close)"}, {"expression": "rank(volume)"}], {})
        tracker.poll(batch_id)
        assert tracker.next_poll_delay(db.get_simulation_batch(batch_id)) == 40
        tracker.poll(batch_id)
        assert calls == ["batch", "child-a", "child-b"]
        clock[0] += 41
        tracker.poll(batch_id)
        assert calls == ["batch", "child-a", "child-b", "batch", "child-b"]
        assert details == ["alpha-a", "alpha-b"]
        assert db.get_simulation_batch(batch_id)["status"] == "completed"
    finally:
        db.close()


def test_unknown_submission_is_stalled_and_cannot_be_reposted(tmp_path):
    db = AlphaDatabase(tmp_path / "unknown.db")
    submissions = []

    def submit(tasks):
        submissions.append(tasks)
        raise transport.SubmissionUncertainError("Submission outcome unknown")

    try:
        tracker = SimulationTracker(db, submit=submit, fetch=lambda _: ({}, 0), detail=lambda _: {})
        with pytest.raises(transport.SubmissionUncertainError):
            tracker.submit([{"expression": "rank(close)"}], {})
        batch_id = db._get_connection().execute("SELECT id FROM simulation_batches").fetchone()[0]
        assert db.get_simulation_batch(batch_id)["status"] == "stalled"
        with pytest.raises(ValueError, match="reconciliation"):
            tracker.submit_existing(batch_id)
        assert len(submissions) == 1
        assert not ResearchBatchWorker._is_retryable_result_error("Submission outcome unknown (HTTP 503)")
        assert not ResearchBatchWorker._is_capacity_limited("Submission outcome unknown (HTTP 503)")
    finally:
        db.close()


def test_crashed_submission_claim_cannot_be_claimed_or_reposted(tmp_path):
    db = AlphaDatabase(tmp_path / "claim.db")
    try:
        batch_id = db.create_simulation_batch([{"expression": "rank(close)"}], {})
        assert db.claim_simulation_submission(batch_id)
        assert not db.claim_simulation_submission(batch_id)
        tracker = SimulationTracker(db, submit=lambda _: pytest.fail("must not repost"), fetch=lambda _: ({}, 0), detail=lambda _: {})
        with pytest.raises(ValueError, match="reconciliation"):
            tracker.submit_existing(batch_id)
        assert db.get_simulation_batch(batch_id)["status"] == "submitting"
    finally:
        db.close()


def test_simulator_resumes_saved_location_after_poll_failure():
    simulator = BrainPlatformSimulator(client=SimpleNamespace(session=None))
    submissions = []
    polls = []
    simulator.submit_batch = lambda *a: submissions.append(a) or "/simulations/existing"

    def poll(location, **kwargs):
        polls.append(location)
        if len(polls) == 1:
            raise requests.ReadTimeout("temporary read failure")
        return [{"id": "alpha", "regular": {"code": "rank(close)"}, "is": {}}]

    simulator.poll_batch = poll
    tasks = [{"expression": "rank(close)"}]
    assert simulator.simulate_batch(tasks)[0].status == "FAILED"
    assert simulator.simulate_batch(tasks)[0].alpha_id == "alpha"
    assert len(submissions) == 1
    assert polls == ["/simulations/existing", "/simulations/existing"]


def test_simulator_does_not_resume_a_batch_with_different_task_decay():
    simulator = BrainPlatformSimulator(client=SimpleNamespace(session=None))
    submissions = []
    simulator.submit_batch = lambda *a: submissions.append(a) or f"/simulations/{len(submissions)}"
    def poll(*args, **kwargs):
        raise requests.ReadTimeout("temporary failure")

    simulator.poll_batch = poll
    simulator.simulate_batch([{"expression": "rank(close)", "decay": 8}])
    simulator.simulate_batch([{"expression": "rank(close)", "decay": 9}])
    assert len(submissions) == 2

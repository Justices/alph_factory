"""Durable submission and polling for BRAIN multi-simulation batches."""

from __future__ import annotations

from datetime import datetime
import time
from typing import Any, Callable, Sequence

from alpha_operator_framework.database import AlphaDatabase, persist_workflow_row
from cnhkmcp.transport import SubmissionUncertainError


Submit = Callable[[list[dict[str, Any]]], str]
Fetch = Callable[[str], tuple[dict[str, Any], float]]
Detail = Callable[[str], dict[str, Any]]


class SimulationTracker:
    """Submit once, persist platform identity, then poll an existing batch."""

    def __init__(self, database: AlphaDatabase, *, submit: Submit, fetch: Fetch, detail: Detail) -> None:
        self.database = database
        self.submit_request = submit
        self.fetch_progress = fetch
        self.fetch_detail = detail

    def submit(self, tasks: Sequence[dict[str, Any]], settings: dict[str, Any]) -> int:
        """Create a local batch, submit it once, and save its platform Location."""
        simulation_type = str(settings.get("simulation_type") or "REGULAR")
        batch_id = self.database.create_simulation_batch(list(tasks), settings, simulation_type=simulation_type)
        if not self.database.claim_simulation_submission(batch_id):
            raise ValueError(f"simulation batch {batch_id} is already being submitted")
        try:
            location = self.submit_request(list(tasks))
            platform_batch_id = location.rstrip("/").split("/")[-1]
            self.database.attach_platform_batch(batch_id, platform_batch_id, location)
            return batch_id
        except Exception as error:
            status = "stalled" if isinstance(error, SubmissionUncertainError) else "failed"
            self.database.record_simulation_progress(batch_id, {}, status=status, error_message=str(error))
            raise

    def submit_existing(self, batch_id: int) -> int:
        """Submit a created batch exactly once; an existing Location is never reposted."""
        batch = self.database.get_simulation_batch(batch_id)
        if not batch:
            raise ValueError(f"simulation batch does not exist: {batch_id}")
        if batch.get("platform_location"):
            return batch_id
        if batch["status"] != "created":
            raise ValueError(f"simulation batch {batch_id} requires reconciliation before resubmission")
        tasks = [
            {"expression": row["expression"], "decay": row["decay"]}
            for row in self.database.get_simulation_results(batch_id)
        ]
        if not self.database.claim_simulation_submission(batch_id):
            raise ValueError(f"simulation batch {batch_id} requires reconciliation before resubmission")
        try:
            location = self.submit_request(tasks)
        except Exception as error:
            status = "stalled" if isinstance(error, SubmissionUncertainError) else "failed"
            self.database.record_simulation_progress(batch_id, {}, status=status, error_message=str(error))
            raise
        self.database.attach_platform_batch(batch_id, location.rstrip("/").split("/")[-1], location)
        return batch_id

    def poll(self, batch_id: int) -> dict[str, Any]:
        """Poll a persisted platform batch once and store every completed child."""
        batch = self.database.get_simulation_batch(batch_id)
        if not batch:
            raise ValueError(f"simulation batch does not exist: {batch_id}")
        if batch["status"] == "completed":
            return batch
        if self.next_poll_delay(batch) > 0:
            return batch
        location = batch.get("platform_location")
        if not location:
            raise ValueError(f"simulation batch {batch_id} has not been submitted")
        progress, retry_after = self.fetch_progress(location)
        progress = dict(progress)
        progress["_next_poll_at"] = time.time() + retry_after
        self.database.record_simulation_progress(batch_id, progress)
        children = progress.get("children") if isinstance(progress, dict) else []
        if not isinstance(children, list):
            children = []
        results = self.database.get_simulation_results(batch_id)
        if not children and len(results) == 1:
            children = [location]
        for sequence_no, child_url in enumerate(children[:len(results)]):
            if results[sequence_no]["status"] in {"completed", "failed"}:
                continue
            if child_url == location:
                child, child_retry_after = progress, retry_after
            else:
                child, child_retry_after = self.fetch_progress(child_url)
            progress["_next_poll_at"] = max(progress["_next_poll_at"], time.time() + child_retry_after)
            self.database.record_simulation_progress(batch_id, progress)
            alpha_id = child.get("alpha") if isinstance(child, dict) else None
            if not alpha_id:
                child_status = str(child.get("status") or "").upper() if isinstance(child, dict) else ""
                if child_status in {"ERROR", "FAILED", "CANCELLED"}:
                    message = str(child.get("message") or child_status)
                    self.database.record_simulation_result(
                        batch_id,
                        sequence_no,
                        status="failed",
                        child_url=child_url,
                        error_message=message,
                    )
                    continue
                self.database.record_simulation_result(batch_id, sequence_no, status="running", child_url=child_url)
                continue
            details = self.fetch_detail(str(alpha_id))
            self.database.record_simulation_result(
                batch_id, sequence_no, status="completed", alpha_id=str(alpha_id), child_url=child_url, result=details,
            )
            settings = _decode_settings(batch.get("settings_json"))
            if batch.get("simulation_type") == "SUPER":
                task = _decode_settings(results[sequence_no].get("task_json"))
                candidate_sha = task.get("candidate_sha")
                if candidate_sha:
                    self.database.mark_super_candidate_result(candidate_sha, alpha_id=str(alpha_id), result=details)
            else:
                persist_workflow_row(self.database, {**details, "alpha_id": str(alpha_id)}, settings, stage="simulation")
        return self.database.get_simulation_batch(batch_id) or batch

    @staticmethod
    def next_poll_delay(batch: dict[str, Any]) -> float:
        progress = _decode_settings(batch.get("progress_json"))
        return max(0.0, float(progress.get("_next_poll_at", 0)) - time.time())

    def mark_stalled_if_expired(
        self,
        batch_id: int,
        max_idle_seconds: float,
        now: str | datetime | None = None,
    ) -> bool:
        """Mark a non-terminal batch stalled after its polling TTL without resubmitting it."""
        batch = self.database.get_simulation_batch(batch_id)
        if not batch or batch.get("status") in {"completed", "failed", "stalled"}:
            return False
        last_polled_at = batch.get("last_polled_at")
        if not last_polled_at:
            return False
        try:
            observed_at = datetime.fromisoformat(str(last_polled_at).replace("Z", "+00:00"))
            current_at = datetime.fromisoformat(now.replace("Z", "+00:00")) if isinstance(now, str) else (now or datetime.now())
        except ValueError:
            return False
        if (current_at - observed_at).total_seconds() < max_idle_seconds:
            return False
        self.database.record_simulation_progress(
            batch_id,
            batch.get("progress_json") or {},
            status="stalled",
            error_message=f"No platform progress for at least {int(max_idle_seconds)} seconds; poll stored Location before any retry.",
        )
        return True


def _decode_settings(raw: str | None) -> dict[str, Any]:
    import json
    try:
        return json.loads(raw or "{}")
    except json.JSONDecodeError:
        return {}


__all__ = ["SimulationTracker"]

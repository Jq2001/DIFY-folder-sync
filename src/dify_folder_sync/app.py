from __future__ import annotations

import logging
import threading
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from typing import Protocol

from dify_folder_sync.config import SyncConfig
from dify_folder_sync.control import FileScanTrigger, ScanTrigger, scan_trigger_path
from dify_folder_sync.domain.enums import SyncAction
from dify_folder_sync.domain.models import ScanResult, ScanSummary, SyncJob, SyncOutcome, SyncPlan, SyncRecord
from dify_folder_sync.execution.queue import JobQueue
from dify_folder_sync.logging import log_event
from dify_folder_sync.storage.sqlite_repository import StateRepository


class Scanner(Protocol):
    def scan(self, scan_id: str) -> ScanResult: ...


class Planner(Protocol):
    def build_plan(self, scan_result: ScanResult, records: Mapping[str, SyncRecord]) -> SyncPlan: ...


class Executor(Protocol):
    def execute(self, job: SyncJob) -> SyncOutcome: ...


class StartupWorkspace(Protocol):
    def cleanup_orphans(self) -> None: ...


class StartupClient(Protocol):
    def validate_dataset(self) -> None: ...

    def ensure_metadata_fields(self) -> Mapping[str, str]: ...

    def close(self) -> None: ...


class SyncApplication:
    def __init__(
        self,
        config: SyncConfig,
        repository: StateRepository,
        scanner: Scanner,
        planner: Planner,
        job_queue: JobQueue,
        executor: Executor,
        *,
        workspace: StartupWorkspace | None = None,
        client: StartupClient | None = None,
        stop_event: threading.Event | None = None,
        scan_trigger: ScanTrigger | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self._config = config
        self._repository = repository
        self._scanner = scanner
        self._planner = planner
        self._job_queue = job_queue
        self._executor = executor
        self._workspace = workspace
        self._client = client
        self._stop_event = stop_event or threading.Event()
        self._scan_trigger = scan_trigger or FileScanTrigger(scan_trigger_path(config.sqlite_path))
        self._logger = logger
        self._scan_lock = threading.Lock()
        self._started = False
        self._heartbeat_path = config.sqlite_path.parent / "heartbeat"

    def start(self) -> None:
        if self._started:
            return
        self._repository.initialize()
        if self._workspace is not None:
            self._workspace.cleanup_orphans()
        if self._client is not None:
            self._client.validate_dataset()
            self._client.ensure_metadata_fields()
        self._job_queue.start(self._executor.execute)
        self._started = True
        self.recover_incomplete_jobs()
        self._write_heartbeat()

    def run_once(self) -> ScanSummary:
        if not self._scan_lock.acquire(blocking=False):
            now = datetime.now(UTC)
            if self._logger is not None:
                log_event(self._logger, logging.WARNING, "scan_overlap_skipped")
            return ScanSummary("overlap-skipped", now, now, {}, "skipped")
        try:
            scan = self._repository.begin_scan()
            result = self._scanner.scan(scan.scan_id)
            self._repository.save_observations(scan.scan_id, result.snapshots)
            records = self._repository.load_records()
            plan = self._planner.build_plan(result, records)
            counts = self._counts(plan, result)
            completed_scan = replace(
                scan,
                created_count=counts["created"],
                updated_count=counts["updated"],
                enabled_count=counts["enabled"],
                disabled_count=counts["disabled"],
                unchanged_count=plan.unchanged_count,
                skipped_count=plan.skipped_count,
                failed_count=len(result.errors),
            )
            self._repository.finish_scan(completed_scan, result)
            self._job_queue.submit(plan.jobs)
            completed_at = datetime.now(UTC)
            status = "completed" if result.completed and result.root_accessible else "degraded"
            self._write_heartbeat()
            return ScanSummary(scan.scan_id, scan.started_at, completed_at, counts, status)
        finally:
            self._scan_lock.release()

    def recover_incomplete_jobs(self, *, now: datetime | None = None) -> None:
        jobs = self._repository.load_recoverable_jobs(now=now)
        if jobs:
            self._job_queue.submit(jobs)

    def run_forever(self) -> None:
        self.start()
        try:
            self._scan_trigger.consume()
            self.run_once()
            while True:
                reason = self._scan_trigger.wait(self._stop_event, self._config.scan_interval_seconds)
                if reason == "stopped" or self._stop_event.is_set():
                    break
                if reason == "manual" and self._logger is not None:
                    log_event(self._logger, logging.INFO, "manual_scan_triggered")
                self.recover_incomplete_jobs()
                self.run_once()
        finally:
            self.shutdown(wait=True)

    def run_single_cycle(self) -> ScanSummary:
        self.start()
        try:
            return self.run_once()
        finally:
            self.shutdown(wait=True)

    def stop(self) -> None:
        self._stop_event.set()

    def shutdown(self, *, wait: bool) -> None:
        if self._started:
            self._job_queue.stop(wait=wait)
            self._started = False
        if self._client is not None:
            self._client.close()

    def healthcheck(self) -> Mapping[str, object]:
        try:
            self._repository.initialize()
            pragmas = self._repository.pragma_values()
            latest = self._repository.latest_scan()
        except Exception as error:
            return {"status": "unhealthy", "reason": f"sqlite:{type(error).__name__}"}
        status = "healthy"
        reason: str | None = None
        if latest is not None and (not latest.root_accessible or not latest.completed):
            status = "degraded"
            reason = "latest_scan_incomplete"
        if self._client is not None:
            try:
                self._client.validate_dataset()
            except Exception:
                status = "degraded"
                reason = "dify_unavailable"
        return {
            "status": status,
            "reason": reason,
            "scan_id": latest.scan_id if latest is not None else None,
            "journal_mode": pragmas["journal_mode"],
            "heartbeat_exists": self._heartbeat_path.is_file(),
        }

    def _write_heartbeat(self) -> None:
        self._heartbeat_path.parent.mkdir(parents=True, exist_ok=True)
        self._heartbeat_path.write_text(datetime.now(UTC).isoformat(), encoding="utf-8")

    @staticmethod
    def _counts(plan: SyncPlan, result: ScanResult) -> dict[str, int]:
        counts = {
            "found": len(result.snapshots),
            "created": 0,
            "updated": 0,
            "enabled": 0,
            "disabled": 0,
            "unchanged": plan.unchanged_count,
            "skipped": plan.skipped_count,
            "failed": len(result.errors),
        }
        action_keys = {
            SyncAction.CREATE: "created",
            SyncAction.UPDATE: "updated",
            SyncAction.ENABLE: "enabled",
            SyncAction.DISABLE: "disabled",
        }
        for job in plan.jobs:
            key = action_keys.get(job.action)
            if key is not None:
                counts[key] += 1
        return counts


__all__ = ["Executor", "Planner", "Scanner", "SyncApplication"]

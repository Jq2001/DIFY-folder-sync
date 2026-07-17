from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from uuid import NAMESPACE_URL, uuid5

from dify_folder_sync.domain.enums import SyncAction, SyncStatus
from dify_folder_sync.domain.models import FileSnapshot, ScanResult, SyncJob, SyncPlan, SyncRecord


def build_sync_key(dataset_id: str, path_key: str) -> str:
    return hashlib.sha256(f"{dataset_id}\0{path_key}".encode()).hexdigest()


def _job_id(scan_id: str, path_key: str, action: SyncAction) -> str:
    return str(uuid5(NAMESPACE_URL, f"dify-folder-sync:{scan_id}:{path_key}:{action.value}"))


class ChangePlanner:
    def __init__(self, dataset_id: str) -> None:
        self._dataset_id = dataset_id

    def build_plan(
        self,
        scan_result: ScanResult,
        records: Mapping[str, SyncRecord],
    ) -> SyncPlan:
        jobs: list[SyncJob] = []
        seen: set[str] = set()
        unchanged_count = 0
        skipped_count = len(scan_result.skipped_files)
        now = datetime.now(UTC)

        for snapshot in scan_result.snapshots:
            seen.add(snapshot.path_key)
            record = records.get(snapshot.path_key)
            if not snapshot.stable or snapshot.content_hash is None:
                skipped_count += 1
                continue
            if record is not None and record.active_job_id is not None:
                unchanged_count += 1
                continue

            action = self._action_for(snapshot, record)
            if action is SyncAction.NONE:
                unchanged_count += 1
                continue

            job_record = self._record_for(snapshot, record, action, scan_result.scan_id, now)
            jobs.append(
                SyncJob(
                    job_id=_job_id(scan_result.scan_id, snapshot.path_key, action),
                    action=action,
                    record=job_record,
                    snapshot=snapshot,
                )
            )

        deletion_allowed = scan_result.root_accessible and scan_result.completed
        if deletion_allowed:
            for path_key, record in records.items():
                if path_key in seen or record.sync_status is SyncStatus.DISABLED or record.active_job_id is not None:
                    continue
                action = SyncAction.DISABLE
                job_record = replace(
                    record,
                    desired_action=action,
                    sync_status=SyncStatus.PENDING,
                    pending_hash=record.synced_hash,
                    updated_at=now,
                )
                jobs.append(SyncJob(_job_id(scan_result.scan_id, path_key, action), action, job_record))

        jobs.sort(key=lambda job: (job.record.path_key, job.action.value))
        return SyncPlan(tuple(jobs), unchanged_count, skipped_count, deletion_allowed)

    @staticmethod
    def _action_for(snapshot: FileSnapshot, record: SyncRecord | None) -> SyncAction:
        if record is None:
            return SyncAction.CREATE
        if record.sync_status is SyncStatus.DISABLED:
            return SyncAction.ENABLE
        if snapshot.content_hash == record.synced_hash:
            return SyncAction.NONE
        if record.dify_document_id is None:
            return SyncAction.CREATE
        return SyncAction.UPDATE

    def _record_for(
        self,
        snapshot: FileSnapshot,
        record: SyncRecord | None,
        action: SyncAction,
        scan_id: str,
        now: datetime,
    ) -> SyncRecord:
        if record is None:
            return SyncRecord(
                path_key=snapshot.path_key,
                relative_path=snapshot.relative_path,
                source_name=snapshot.source_name,
                extension=snapshot.extension,
                sync_key=build_sync_key(self._dataset_id, snapshot.path_key),
                observed_size=snapshot.size_bytes,
                observed_mtime_ns=snapshot.mtime_ns,
                observed_hash=snapshot.content_hash,
                last_seen_scan_id=scan_id,
                pending_hash=snapshot.content_hash,
                desired_action=action,
                sync_status=SyncStatus.PENDING,
                first_seen_at=now,
                updated_at=now,
            )
        return replace(
            record,
            relative_path=snapshot.relative_path,
            source_name=snapshot.source_name,
            extension=snapshot.extension,
            observed_size=snapshot.size_bytes,
            observed_mtime_ns=snapshot.mtime_ns,
            observed_hash=snapshot.content_hash,
            last_seen_scan_id=scan_id,
            pending_hash=snapshot.content_hash,
            desired_action=action,
            sync_status=SyncStatus.PENDING,
            updated_at=now,
        )


__all__ = ["ChangePlanner", "build_sync_key"]

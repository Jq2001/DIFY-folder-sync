from __future__ import annotations

SCHEMA_VERSION = 1

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS schema_version (
    version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS scan_runs (
    scan_id TEXT PRIMARY KEY,
    started_at TEXT NOT NULL,
    completed_at TEXT,
    root_accessible INTEGER NOT NULL DEFAULT 0,
    completed INTEGER NOT NULL DEFAULT 0,
    found_count INTEGER NOT NULL DEFAULT 0,
    created_count INTEGER NOT NULL DEFAULT 0,
    updated_count INTEGER NOT NULL DEFAULT 0,
    enabled_count INTEGER NOT NULL DEFAULT 0,
    disabled_count INTEGER NOT NULL DEFAULT 0,
    unchanged_count INTEGER NOT NULL DEFAULT 0,
    skipped_count INTEGER NOT NULL DEFAULT 0,
    failed_count INTEGER NOT NULL DEFAULT 0,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS file_records (
    path_key TEXT PRIMARY KEY,
    relative_path TEXT NOT NULL,
    source_name TEXT NOT NULL,
    extension TEXT NOT NULL,
    sync_key TEXT NOT NULL UNIQUE,
    observed_size INTEGER,
    observed_mtime_ns INTEGER,
    observed_hash TEXT,
    last_seen_scan_id TEXT,
    synced_hash TEXT,
    pending_hash TEXT,
    remote_name TEXT,
    dify_document_id TEXT,
    dify_batch_id TEXT,
    ingestion_mode TEXT,
    source_kind TEXT,
    desired_action TEXT NOT NULL,
    sync_status TEXT NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0,
    next_retry_at TEXT,
    last_error_code TEXT,
    last_error_message TEXT,
    last_error_stage TEXT,
    first_seen_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_synced_at TEXT,
    active_job_id TEXT
);

CREATE INDEX IF NOT EXISTS idx_file_records_status_retry
ON file_records(sync_status, next_retry_at, updated_at);
"""

__all__ = ["SCHEMA_SQL", "SCHEMA_VERSION"]

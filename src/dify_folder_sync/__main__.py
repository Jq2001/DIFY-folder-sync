from __future__ import annotations

import argparse
import json
import signal
import sys
import threading
from collections.abc import Sequence

from pydantic import ValidationError

from dify_folder_sync.app import SyncApplication
from dify_folder_sync.config import SyncConfig
from dify_folder_sync.control import FileScanTrigger, scan_trigger_path
from dify_folder_sync.dify.client import DifyKnowledgeClient
from dify_folder_sync.dify.index_monitor import IndexMonitor
from dify_folder_sync.domain.errors import SyncError
from dify_folder_sync.execution.executor import SyncExecutor
from dify_folder_sync.execution.queue import LocalJobQueue
from dify_folder_sync.execution.retry import RetryPolicy
from dify_folder_sync.logging import configure_logging
from dify_folder_sync.planning.change_planner import ChangePlanner
from dify_folder_sync.processing.ocr import OCRAdapter
from dify_folder_sync.processing.office_converter import OfficeConverter
from dify_folder_sync.processing.pdf_inspector import PDFInspector
from dify_folder_sync.processing.preparer import DocumentPreparer
from dify_folder_sync.processing.temp_workspace import TemporaryWorkspace
from dify_folder_sync.scanner.folder_scanner import FolderScanner
from dify_folder_sync.storage.sqlite_repository import StateRepository, resolve_dataset_state_path


def build_application(config: SyncConfig | None = None) -> SyncApplication:
    settings = config or SyncConfig()  # type: ignore[call-arg]
    logger = configure_logging(level=settings.log_level)
    stop_event = threading.Event()
    state_path = resolve_dataset_state_path(settings.sqlite_path, settings.dify_dataset_id)
    repository = StateRepository(
        state_path,
        dataset_id=settings.dify_dataset_id,
        source_dir=settings.source_dir,
    )
    workspace = TemporaryWorkspace(settings.temp_dir)
    scanner = FolderScanner(settings, known_records=repository.load_records)
    planner = ChangePlanner(settings.dify_dataset_id)
    job_queue = LocalJobQueue(
        worker_count=settings.sync_workers,
        capacity=max(16, settings.sync_workers * 4),
    )
    client = DifyKnowledgeClient(
        settings.dify_base_url,
        settings.dify_dataset_id,
        settings.dify_api_key,
        verify_tls=settings.verify_tls,
        logger=logger,
    )
    preparer = DocumentPreparer(
        workspace,
        OfficeConverter(),
        PDFInspector(),
        OCRAdapter(settings.ocr_language, workers=settings.ocr_workers),
        max_file_size_bytes=settings.max_file_size_bytes,
    )
    monitor = IndexMonitor(
        client,
        poll_seconds=settings.index_poll_seconds,
        timeout_seconds=settings.index_timeout_seconds,
        stop_event=stop_event,
    )
    executor = SyncExecutor(
        repository,
        preparer,
        client,
        monitor,
        RetryPolicy(max_retries=settings.max_retries),
        job_queue=job_queue,
    )
    return SyncApplication(
        settings,
        repository,
        scanner,
        planner,
        job_queue,
        executor,
        workspace=workspace,
        client=client,
        stop_event=stop_event,
        logger=logger,
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dify-folder-sync", description="Synchronize a folder with a Dify knowledge base."
    )
    parser.add_argument("command", choices=("run", "run-once", "scan-now", "healthcheck"))
    return parser


def request_manual_scan() -> None:
    settings = SyncConfig()  # type: ignore[call-arg]
    FileScanTrigger(scan_trigger_path(settings.sqlite_path)).request()


def _install_signal_handlers(application: SyncApplication) -> None:
    def stop(_signum: int, _frame: object) -> None:
        application.stop()

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "scan-now":
            request_manual_scan()
            print(json.dumps({"status": "accepted", "command": "scan-now"}, ensure_ascii=False))
            return 0
        application = build_application()
        if args.command == "run":
            _install_signal_handlers(application)
            application.run_forever()
            return 0
        if args.command == "run-once":
            summary = application.run_single_cycle()
            print(
                json.dumps(
                    {
                        "scan_id": summary.scan_id,
                        "status": summary.status,
                        "counts": dict(summary.counts),
                    },
                    ensure_ascii=False,
                )
            )
            return 0 if summary.status == "completed" else 2
        health = application.healthcheck()
        print(json.dumps(dict(health), ensure_ascii=False))
        application.shutdown(wait=False)
        return 1 if health["status"] == "unhealthy" else 0
    except (ValidationError, SyncError) as error:
        print(json.dumps({"status": "error", "error": str(error)}, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

from __future__ import annotations

import json
import logging
import threading
from collections.abc import Mapping, Sequence
from typing import BinaryIO, Literal

import httpx
from pydantic import BaseModel, SecretStr, ValidationError

from dify_folder_sync.dify.models import (
    DatasetResponse,
    DocumentBatchResponse,
    DocumentListResponse,
    IndexingStatusResponse,
    MetadataFieldResponse,
    MetadataListResponse,
    SimpleResultResponse,
)
from dify_folder_sync.domain.enums import SyncAction
from dify_folder_sync.domain.errors import SyncError
from dify_folder_sync.domain.models import (
    DifySubmission,
    IndexResult,
    MetadataFieldMap,
    PreparedDocument,
    RemoteDocument,
)
from dify_folder_sync.logging import log_event

_SOURCE_METADATA_FIELDS = ("source_name", "source_path", "source_hash", "sync_key")
_INITIAL_DATASET_SETTINGS: Mapping[str, object] = {
    "indexing_technique": "high_quality",
    "process_rule": {"mode": "automatic"},
}


class DifyKnowledgeClient:
    def __init__(
        self,
        base_url: str,
        dataset_id: str,
        api_key: str | SecretStr,
        *,
        verify_tls: bool = True,
        connect_timeout_seconds: float = 10,
        read_timeout_seconds: float = 60,
        client: httpx.Client | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self._dataset_id = dataset_id
        secret = api_key if isinstance(api_key, SecretStr) else SecretStr(api_key)
        self._secret = secret
        timeout = httpx.Timeout(read_timeout_seconds, connect=connect_timeout_seconds)
        self._owns_client = client is None
        self._client = client or httpx.Client(
            base_url=base_url.rstrip("/"),
            headers={"Authorization": f"Bearer {secret.get_secret_value()}"},
            timeout=timeout,
            verify=verify_tls,
        )
        self._logger = logger
        self._metadata_fields: dict[str, str] | None = None
        self._indexing_technique: str | None = None
        self._dataset_requires_initialization = False
        self._dataset_initialization_lock = threading.Lock()

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def validate_dataset(self) -> None:
        response = self._request("GET", self._dataset_path, stage="startup", not_found_code="dataset_not_found")
        dataset = self._parse(DatasetResponse, response, stage="startup")
        if dataset.indexing_technique is None:
            if dataset.document_count != 0:
                raise SyncError(
                    "index_configuration_unavailable",
                    "non-empty dataset indexing technique is not configured",
                    "startup",
                    False,
                )
            with self._dataset_initialization_lock:
                self._indexing_technique = "high_quality"
                self._dataset_requires_initialization = True
            return
        if dataset.indexing_technique == "high_quality" and not dataset.embedding_available:
            raise SyncError(
                "index_configuration_unavailable",
                "dataset embedding configuration is unavailable",
                "startup",
                False,
            )
        with self._dataset_initialization_lock:
            self._indexing_technique = dataset.indexing_technique
            self._dataset_requires_initialization = False

    def ensure_metadata_fields(self) -> MetadataFieldMap:
        response = self._request("GET", f"{self._dataset_path}/metadata", stage="metadata")
        existing = self._parse(MetadataListResponse, response, stage="metadata")
        fields = {field.name: field.id for field in existing.doc_metadata if field.name in _SOURCE_METADATA_FIELDS}
        for name in _SOURCE_METADATA_FIELDS:
            if name in fields:
                continue
            created_response = self._request(
                "POST",
                f"{self._dataset_path}/metadata",
                stage="metadata",
                json={"type": "string", "name": name},
            )
            created = self._parse(MetadataFieldResponse, created_response, stage="metadata")
            fields[name] = created.id
        self._metadata_fields = fields
        return dict(fields)

    def reconcile_document(self, sync_key: str, remote_name: str) -> RemoteDocument | None:
        response = self._request(
            "GET",
            f"{self._dataset_path}/documents",
            stage="reconcile",
            params={"keyword": remote_name, "page": 1, "limit": 100},
        )
        documents = self._parse(DocumentListResponse, response, stage="reconcile")
        candidates = [document for document in documents.data if document.name == remote_name]
        if not candidates:
            return None
        if len(candidates) > 1:
            raise SyncError(
                "reconcile_conflict",
                "multiple remote documents have the expected sync identity",
                "reconcile",
                False,
            )

        document = candidates[0]
        metadata = {item.name: str(item.value) for item in document.doc_metadata if item.value is not None}
        metadata_sync_key = metadata.get("sync_key")
        if metadata_sync_key is not None and metadata_sync_key != sync_key:
            raise SyncError("reconcile_conflict", "remote document has conflicting sync identity", "reconcile", False)
        if metadata_sync_key is None and not self._remote_name_binds_sync_key(remote_name, sync_key):
            raise SyncError("reconcile_conflict", "remote document identity cannot be verified", "reconcile", False)

        return RemoteDocument(
            document_id=document.id,
            name=document.name,
            enabled=document.enabled is not False,
            indexing_status=document.indexing_status,
            batch_id=document.batch,
            metadata=metadata,
        )

    def create_by_file(self, document: PreparedDocument) -> DifySubmission:
        self._require_mode(document, "file")
        assert document.upload_path is not None
        if not self._dataset_requires_initialization:
            return self._create_by_file(document, initialize_dataset=False)
        with self._dataset_initialization_lock:
            initialize_dataset = self._dataset_requires_initialization
            submission = self._create_by_file(document, initialize_dataset=initialize_dataset)
            if initialize_dataset:
                self._dataset_requires_initialization = False
            return submission

    def create_by_text(self, document: PreparedDocument) -> DifySubmission:
        self._require_mode(document, "text")
        if self._indexing_technique is None:
            raise SyncError(
                "index_configuration_unavailable",
                "dataset indexing technique is unavailable",
                "submit",
                False,
            )
        if not self._dataset_requires_initialization:
            return self._create_by_text(document, initialize_dataset=False)
        with self._dataset_initialization_lock:
            initialize_dataset = self._dataset_requires_initialization
            submission = self._create_by_text(document, initialize_dataset=initialize_dataset)
            if initialize_dataset:
                self._dataset_requires_initialization = False
            return submission

    def _create_by_file(self, document: PreparedDocument, *, initialize_dataset: bool) -> DifySubmission:
        response = self._send_file(
            "POST",
            f"{self._dataset_path}/document/create-by-file",
            document,
            settings=_INITIAL_DATASET_SETTINGS if initialize_dataset else None,
        )
        return self._submission(response, SyncAction.CREATE, stage="submit")

    def _create_by_text(self, document: PreparedDocument, *, initialize_dataset: bool) -> DifySubmission:
        payload: dict[str, object] = {
            "name": document.remote_name,
            "text": document.text_content,
            "indexing_technique": self._indexing_technique,
        }
        if initialize_dataset:
            payload["process_rule"] = {"mode": "automatic"}
        response = self._request(
            "POST",
            f"{self._dataset_path}/document/create-by-text",
            stage="submit",
            json=payload,
        )
        return self._submission(response, SyncAction.CREATE, stage="submit")

    def update_by_file(self, document_id: str, document: PreparedDocument) -> DifySubmission:
        self._require_mode(document, "file")
        response = self._send_file(
            "PATCH",
            f"{self._dataset_path}/documents/{document_id}",
            document,
            not_found_code="remote_document_missing",
        )
        submission = self._submission(response, SyncAction.UPDATE, stage="submit")
        return DifySubmission(document_id, submission.batch_id, SyncAction.UPDATE, submission.initial_status)

    def update_by_text(self, document_id: str, document: PreparedDocument) -> DifySubmission:
        self._require_mode(document, "text")
        response = self._request(
            "POST",
            f"{self._dataset_path}/documents/{document_id}/update-by-text",
            stage="submit",
            not_found_code="remote_document_missing",
            json={"name": document.remote_name, "text": document.text_content},
        )
        submission = self._submission(response, SyncAction.UPDATE, stage="submit")
        return DifySubmission(document_id, submission.batch_id, SyncAction.UPDATE, submission.initial_status)

    def get_indexing_status(self, batch_id: str) -> IndexResult:
        response = self._request(
            "GET",
            f"{self._dataset_path}/documents/{batch_id}/indexing-status",
            stage="index",
        )
        status_response = self._parse(IndexingStatusResponse, response, stage="index")
        if not status_response.data:
            raise SyncError("invalid_response", "indexing response contained no documents", "index", True)
        item = status_response.data[0]
        error = None
        if item.error or item.indexing_status in {"error", "stopped"}:
            error = SyncError("index_failed", item.error or "document indexing failed", "index", True)
        return IndexResult(
            document_id=item.id,
            batch_id=batch_id,
            status=item.indexing_status,
            completed_segments=item.completed_segments or 0,
            total_segments=item.total_segments or 0,
            error=error,
        )

    def update_metadata(self, document_id: str, metadata: Mapping[str, str]) -> None:
        fields = self._metadata_fields or dict(self.ensure_metadata_fields())
        metadata_list = [
            {"id": fields[name], "name": name, "value": metadata[name]}
            for name in _SOURCE_METADATA_FIELDS
            if name in metadata and name in fields
        ]
        response = self._request(
            "POST",
            f"{self._dataset_path}/documents/metadata",
            stage="metadata",
            json={
                "operation_data": [{"document_id": document_id, "metadata_list": metadata_list, "partial_update": True}]
            },
        )
        self._parse(SimpleResultResponse, response, stage="metadata")

    def enable_documents(self, document_ids: Sequence[str]) -> None:
        self._update_document_status("enable", document_ids)

    def disable_documents(self, document_ids: Sequence[str]) -> None:
        self._update_document_status("disable", document_ids)

    @property
    def _dataset_path(self) -> str:
        return f"/datasets/{self._dataset_id}"

    def _update_document_status(self, action: Literal["enable", "disable"], document_ids: Sequence[str]) -> None:
        if not document_ids:
            return
        response = self._request(
            "PATCH",
            f"{self._dataset_path}/documents/status/{action}",
            stage="status",
            json={"document_ids": list(document_ids)},
        )
        self._parse(SimpleResultResponse, response, stage="status")

    def _send_file(
        self,
        method: str,
        path: str,
        document: PreparedDocument,
        *,
        not_found_code: str = "dataset_not_found",
        settings: Mapping[str, object] | None = None,
    ) -> httpx.Response:
        upload_path = document.upload_path
        if upload_path is None:
            raise SyncError("invalid_document", "file document has no upload path", "prepare", False)
        try:
            with upload_path.open("rb") as stream:
                return self._request(
                    method,
                    path,
                    stage="submit",
                    not_found_code=not_found_code,
                    data={"data": json.dumps(settings or {})},
                    files={"file": (document.remote_name, stream, "application/octet-stream")},
                )
        except OSError as error:
            raise SyncError("file_read_failed", "prepared file could not be read", "submit", True) from error

    def _request(
        self,
        method: str,
        path: str,
        *,
        stage: str,
        not_found_code: str = "dataset_not_found",
        params: Mapping[str, str | int] | None = None,
        json: object | None = None,
        data: Mapping[str, str] | None = None,
        files: Mapping[str, tuple[str, BinaryIO, str]] | None = None,
    ) -> httpx.Response:
        try:
            response = self._client.request(method, path, params=params, json=json, data=data, files=files)
        except httpx.TimeoutException as error:
            raise SyncError("network_timeout", "Dify request timed out", stage, True) from error
        except httpx.RequestError as error:
            raise SyncError("connection_failed", "Dify request failed", stage, True) from error
        if self._logger is not None:
            log_event(
                self._logger, logging.DEBUG, "dify_request", method=method, path=path, status=response.status_code
            )
        if response.status_code < 400:
            return response
        status = response.status_code
        if status == 401:
            code, retryable = "unauthorized", False
        elif status == 403:
            code, retryable = "forbidden", False
        elif status == 404:
            code, retryable = not_found_code, False
        elif status == 429:
            code, retryable = "rate_limited", True
        elif status >= 500:
            code, retryable = "server_error", True
        else:
            code, retryable = "http_error", False
        raise SyncError(code, f"Dify returned HTTP {status}", stage, retryable, status)

    @staticmethod
    def _parse[ModelT: BaseModel](model: type[ModelT], response: httpx.Response, *, stage: str) -> ModelT:
        try:
            return model.model_validate(response.json())
        except (ValueError, ValidationError) as error:
            raise SyncError("invalid_response", "Dify returned a malformed response", stage, True) from error

    @classmethod
    def _submission(cls, response: httpx.Response, action: SyncAction, *, stage: str) -> DifySubmission:
        parsed = cls._parse(DocumentBatchResponse, response, stage=stage)
        return DifySubmission(parsed.document.id, parsed.batch, action, parsed.document.indexing_status)

    @staticmethod
    def _require_mode(document: PreparedDocument, mode: Literal["file", "text"]) -> None:
        if document.ingestion_mode != mode:
            raise SyncError("invalid_document", f"expected {mode} ingestion mode", "prepare", False)

    @staticmethod
    def _remote_name_binds_sync_key(remote_name: str, sync_key: str) -> bool:
        marker = f"--{sync_key}"
        marker_index = remote_name.rfind(marker)
        if marker_index < 0:
            return False
        remainder = remote_name[marker_index + len(marker) :]
        return not remainder or remainder.startswith(".")


__all__ = ["DifyKnowledgeClient"]

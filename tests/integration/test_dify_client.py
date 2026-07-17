from __future__ import annotations

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
import pytest
import respx

from dify_folder_sync.dify.client import DifyKnowledgeClient
from dify_folder_sync.domain.enums import SyncAction
from dify_folder_sync.domain.errors import SyncError
from dify_folder_sync.domain.models import IndexResult, PreparedDocument

BASE_URL = "https://dify.example.test/v1"
DATASET_ID = "11111111-1111-1111-1111-111111111111"
DOCUMENT_ID = "22222222-2222-2222-2222-222222222222"


def _client() -> DifyKnowledgeClient:
    return DifyKnowledgeClient(BASE_URL, DATASET_ID, "df-secret", verify_tls=True)


def _response(document_id: str = DOCUMENT_ID, batch: str = "batch-1") -> dict[str, object]:
    return {"document": {"id": document_id, "name": "managed.txt", "indexing_status": "waiting"}, "batch": batch}


def test_client_uses_bearer_auth_and_v1_base_url() -> None:
    with respx.mock(assert_all_called=True) as router:
        route = router.get(f"{BASE_URL}/datasets/{DATASET_ID}").mock(
            return_value=httpx.Response(
                200, json={"id": DATASET_ID, "indexing_technique": "economy", "embedding_available": True}
            )
        )
        _client().validate_dataset()

    request = route.calls[0].request
    assert request.headers["authorization"] == "Bearer df-secret"
    assert request.url.path.startswith("/v1/datasets/")


def test_response_models_reject_malformed_document_and_index_payloads() -> None:
    from pydantic import ValidationError

    from dify_folder_sync.dify.models import DocumentBatchResponse, IndexingStatusResponse

    with pytest.raises(ValidationError):
        DocumentBatchResponse.model_validate({"document": {"name": "missing-id"}})
    with pytest.raises(ValidationError):
        IndexingStatusResponse.model_validate({"data": [{"id": DOCUMENT_ID}]})


def test_http_timeout_is_classified_without_exposing_authorization() -> None:
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{BASE_URL}/datasets/{DATASET_ID}").mock(side_effect=httpx.ReadTimeout("timeout"))
        with pytest.raises(SyncError) as caught:
            _client().validate_dataset()

    assert caught.value.code == "network_timeout"
    assert caught.value.retryable is True
    assert "df-secret" not in str(caught.value)
    assert "Authorization" not in str(caught.value)


def test_validate_dataset_rejects_missing_index_configuration() -> None:
    with respx.mock:
        respx.get(f"{BASE_URL}/datasets/{DATASET_ID}").mock(
            return_value=httpx.Response(
                200,
                json={"id": DATASET_ID, "indexing_technique": "high_quality", "embedding_available": False},
            )
        )
        with pytest.raises(SyncError, match="index_configuration_unavailable"):
            _client().validate_dataset()


def test_validate_dataset_allows_uninitialized_empty_dataset() -> None:
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{BASE_URL}/datasets/{DATASET_ID}").mock(
            return_value=httpx.Response(
                200,
                json={
                    "id": DATASET_ID,
                    "document_count": 0,
                    "indexing_technique": None,
                    "embedding_available": True,
                },
            )
        )
        _client().validate_dataset()


def test_validate_dataset_rejects_uninitialized_nonempty_dataset() -> None:
    with respx.mock:
        respx.get(f"{BASE_URL}/datasets/{DATASET_ID}").mock(
            return_value=httpx.Response(
                200,
                json={
                    "id": DATASET_ID,
                    "document_count": 1,
                    "indexing_technique": None,
                    "embedding_available": True,
                },
            )
        )
        with pytest.raises(SyncError) as caught:
            _client().validate_dataset()

    assert caught.value.code == "index_configuration_unavailable"
    assert caught.value.stage == "startup"
    assert caught.value.retryable is False


def test_empty_dataset_first_file_create_initializes_indexing_without_model_name(tmp_path: Path) -> None:
    upload = tmp_path / "upload.txt"
    upload.write_text("content", encoding="utf-8")
    document = PreparedDocument("job", "file", "managed--0123456789ab.txt", upload_path=upload)
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{BASE_URL}/datasets/{DATASET_ID}").mock(
            return_value=httpx.Response(
                200,
                json={"id": DATASET_ID, "document_count": 0, "indexing_technique": None},
            )
        )
        create = router.post(f"{BASE_URL}/datasets/{DATASET_ID}/document/create-by-file").mock(
            return_value=httpx.Response(200, json=_response())
        )
        client = _client()
        client.validate_dataset()
        client.create_by_file(document)

    body = create.calls[0].request.content
    assert b'"indexing_technique": "high_quality"' in body
    assert b'"process_rule": {"mode": "automatic"}' in body
    assert b"embedding_model" not in body


def test_empty_dataset_first_text_create_initializes_then_later_creates_inherit() -> None:
    first = PreparedDocument("job-1", "text", "first.txt", text_content="first")
    second = PreparedDocument("job-2", "text", "second.txt", text_content="second")
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{BASE_URL}/datasets/{DATASET_ID}").mock(
            return_value=httpx.Response(
                200,
                json={"id": DATASET_ID, "document_count": 0, "indexing_technique": None},
            )
        )
        create = router.post(f"{BASE_URL}/datasets/{DATASET_ID}/document/create-by-text").mock(
            side_effect=[httpx.Response(200, json=_response()), httpx.Response(200, json=_response(batch="batch-2"))]
        )
        client = _client()
        client.validate_dataset()
        client.create_by_text(first)
        client.create_by_text(second)

    first_payload = json.loads(create.calls[0].request.content)
    second_payload = json.loads(create.calls[1].request.content)
    assert first_payload["indexing_technique"] == "high_quality"
    assert first_payload["process_rule"] == {"mode": "automatic"}
    assert "embedding_model" not in first_payload
    assert second_payload == {"name": "second.txt", "text": "second", "indexing_technique": "high_quality"}


def test_empty_dataset_concurrent_creates_only_initialize_once() -> None:
    documents = (
        PreparedDocument("job-1", "text", "first.txt", text_content="first"),
        PreparedDocument("job-2", "text", "second.txt", text_content="second"),
    )
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{BASE_URL}/datasets/{DATASET_ID}").mock(
            return_value=httpx.Response(
                200,
                json={"id": DATASET_ID, "document_count": 0, "indexing_technique": None},
            )
        )
        create = router.post(f"{BASE_URL}/datasets/{DATASET_ID}/document/create-by-text").mock(
            return_value=httpx.Response(200, json=_response())
        )
        client = _client()
        client.validate_dataset()
        with ThreadPoolExecutor(max_workers=2) as executor:
            list(executor.map(client.create_by_text, documents))

    payloads = [json.loads(call.request.content) for call in create.calls]
    assert sum("process_rule" in payload for payload in payloads) == 1


def test_empty_dataset_failed_first_create_keeps_initialization_for_retry() -> None:
    document = PreparedDocument("job", "text", "first.txt", text_content="first")
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{BASE_URL}/datasets/{DATASET_ID}").mock(
            return_value=httpx.Response(
                200,
                json={"id": DATASET_ID, "document_count": 0, "indexing_technique": None},
            )
        )
        create = router.post(f"{BASE_URL}/datasets/{DATASET_ID}/document/create-by-text").mock(
            side_effect=[httpx.Response(500), httpx.Response(200, json=_response())]
        )
        client = _client()
        client.validate_dataset()
        with pytest.raises(SyncError):
            client.create_by_text(document)
        client.create_by_text(document)

    payloads = [json.loads(call.request.content) for call in create.calls]
    assert all(payload["process_rule"] == {"mode": "automatic"} for payload in payloads)


def test_ensure_metadata_fields_reuses_existing_and_creates_missing_fields() -> None:
    existing = {"id": "meta-source-name", "name": "source_name", "type": "string", "count": 1}
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{BASE_URL}/datasets/{DATASET_ID}/metadata").mock(
            return_value=httpx.Response(200, json={"doc_metadata": [existing], "built_in_field_enabled": False})
        )
        create = router.post(f"{BASE_URL}/datasets/{DATASET_ID}/metadata").mock(
            side_effect=[
                httpx.Response(201, json={"id": f"meta-{name}", "name": name, "type": "string"})
                for name in ("source_path", "source_hash", "sync_key")
            ]
        )
        fields = _client().ensure_metadata_fields()

    assert fields == {
        "source_name": "meta-source-name",
        "source_path": "meta-source_path",
        "source_hash": "meta-source_hash",
        "sync_key": "meta-sync_key",
    }
    assert [json.loads(call.request.content)["name"] for call in create.calls] == [
        "source_path",
        "source_hash",
        "sync_key",
    ]


def test_create_by_file_uses_deterministic_multipart_name_and_inherits_dataset_settings(tmp_path: Path) -> None:
    upload = tmp_path / "upload.txt"
    upload.write_text("content", encoding="utf-8")
    document = PreparedDocument("job", "file", "managed--0123456789ab.txt", upload_path=upload)
    with respx.mock(assert_all_called=True) as router:
        route = router.post(f"{BASE_URL}/datasets/{DATASET_ID}/document/create-by-file").mock(
            return_value=httpx.Response(200, json=_response())
        )
        submission = _client().create_by_file(document)

    body = route.calls[0].request.content
    assert b"managed--0123456789ab.txt" in body
    assert b"process_rule" not in body and b"embedding_model" not in body and b"rerank" not in body
    assert submission.document_id == DOCUMENT_ID
    assert submission.batch_id == "batch-1"
    assert submission.operation is SyncAction.CREATE


def test_create_by_text_inherits_dataset_indexing_technique() -> None:
    document = PreparedDocument("job", "text", "scan--0123456789ab.pdf", text_content="ocr text")
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{BASE_URL}/datasets/{DATASET_ID}").mock(
            return_value=httpx.Response(
                200,
                json={"id": DATASET_ID, "indexing_technique": "high_quality", "embedding_available": True},
            )
        )
        route = router.post(f"{BASE_URL}/datasets/{DATASET_ID}/document/create-by-text").mock(
            return_value=httpx.Response(200, json=_response())
        )
        client = _client()
        client.validate_dataset()
        submission = client.create_by_text(document)

    payload = json.loads(route.calls[0].request.content)
    assert payload == {
        "name": document.remote_name,
        "text": "ocr text",
        "indexing_technique": "high_quality",
    }
    assert "embedding_model" not in payload
    assert "process_rule" not in payload
    assert submission.operation is SyncAction.CREATE


@pytest.mark.parametrize(("mode", "method", "suffix"), [("file", "PATCH", ""), ("text", "POST", "/update-by-text")])
def test_update_by_file_or_text_reuses_document_id(
    tmp_path: Path,
    mode: str,
    method: str,
    suffix: str,
) -> None:
    upload = tmp_path / "upload.txt"
    upload.write_text("content", encoding="utf-8")
    document = (
        PreparedDocument("job", "file", "managed.txt", upload_path=upload)
        if mode == "file"
        else PreparedDocument("job", "text", "managed.txt", text_content="updated")
    )
    url = f"{BASE_URL}/datasets/{DATASET_ID}/documents/{DOCUMENT_ID}{suffix}"
    with respx.mock(assert_all_called=True) as router:
        route = router.request(method, url).mock(return_value=httpx.Response(200, json=_response(batch="batch-2")))
        client = _client()
        submission = (
            client.update_by_file(DOCUMENT_ID, document)
            if mode == "file"
            else client.update_by_text(DOCUMENT_ID, document)
        )

    assert route.called
    assert submission.document_id == DOCUMENT_ID
    assert submission.batch_id == "batch-2"
    assert submission.operation is SyncAction.UPDATE


def test_update_404_is_classified_as_remote_document_missing() -> None:
    document = PreparedDocument("job", "text", "managed.txt", text_content="updated")
    with respx.mock:
        respx.post(f"{BASE_URL}/datasets/{DATASET_ID}/documents/{DOCUMENT_ID}/update-by-text").mock(
            return_value=httpx.Response(404, json={"code": "not_found"})
        )
        with pytest.raises(SyncError) as caught:
            _client().update_by_text(DOCUMENT_ID, document)
    assert caught.value.code == "remote_document_missing"
    assert caught.value.retryable is False


def test_reconcile_accepts_a_unique_name_bound_to_the_full_sync_key_without_metadata() -> None:
    sync_key = "1" * 64
    remote_name = f"managed--{sync_key}.txt"
    documents = [
        {
            "id": DOCUMENT_ID,
            "name": remote_name,
            "enabled": True,
            "indexing_status": "completed",
            "batch": "batch-recovered",
            "doc_metadata": [],
        },
    ]
    with respx.mock:
        respx.get(f"{BASE_URL}/datasets/{DATASET_ID}/documents").mock(
            return_value=httpx.Response(
                200, json={"data": documents, "has_more": False, "limit": 100, "total": 2, "page": 1}
            )
        )
        found = _client().reconcile_document(sync_key, remote_name)
    assert found is not None and found.document_id == DOCUMENT_ID
    assert found.batch_id == "batch-recovered"


def test_reconcile_rejects_an_exact_name_with_conflicting_sync_key_metadata() -> None:
    sync_key = "2" * 64
    remote_name = f"managed--{sync_key}.txt"
    documents = [
        {
            "id": DOCUMENT_ID,
            "name": remote_name,
            "enabled": True,
            "indexing_status": "completed",
            "batch": "batch-recovered",
            "doc_metadata": [{"id": "meta-sync", "name": "sync_key", "type": "string", "value": "different-sync-key"}],
        }
    ]
    with respx.mock:
        respx.get(f"{BASE_URL}/datasets/{DATASET_ID}/documents").mock(
            return_value=httpx.Response(
                200, json={"data": documents, "has_more": False, "limit": 100, "total": 1, "page": 1}
            )
        )
        with pytest.raises(SyncError, match="conflicting sync identity"):
            _client().reconcile_document(sync_key, remote_name)


def test_indexing_status_metadata_and_document_status_paths() -> None:
    with respx.mock(assert_all_called=True) as router:
        router.get(f"{BASE_URL}/datasets/{DATASET_ID}/documents/batch-1/indexing-status").mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": DOCUMENT_ID,
                            "indexing_status": "completed",
                            "completed_segments": 2,
                            "total_segments": 2,
                            "error": None,
                        }
                    ]
                },
            )
        )
        router.get(f"{BASE_URL}/datasets/{DATASET_ID}/metadata").mock(
            return_value=httpx.Response(
                200,
                json={
                    "doc_metadata": [
                        {"id": f"meta-{name}", "name": name, "type": "string", "count": 0}
                        for name in ("source_name", "source_path", "source_hash", "sync_key")
                    ],
                    "built_in_field_enabled": False,
                },
            )
        )
        metadata_route = router.post(f"{BASE_URL}/datasets/{DATASET_ID}/documents/metadata").mock(
            return_value=httpx.Response(200, json={"result": "success"})
        )
        enable = router.patch(f"{BASE_URL}/datasets/{DATASET_ID}/documents/status/enable").mock(
            return_value=httpx.Response(200, json={"result": "success"})
        )
        disable = router.patch(f"{BASE_URL}/datasets/{DATASET_ID}/documents/status/disable").mock(
            return_value=httpx.Response(200, json={"result": "success"})
        )
        client = _client()
        status = client.get_indexing_status("batch-1")
        client.update_metadata(
            DOCUMENT_ID, {"source_name": "a.txt", "source_path": "a.txt", "source_hash": "hash", "sync_key": "sync"}
        )
        client.enable_documents([DOCUMENT_ID])
        client.disable_documents([DOCUMENT_ID])

    assert status.status == "completed" and status.completed_segments == 2
    metadata_payload = json.loads(metadata_route.calls[0].request.content)
    assert metadata_payload["operation_data"][0]["document_id"] == DOCUMENT_ID
    assert json.loads(enable.calls[0].request.content) == {"document_ids": [DOCUMENT_ID]}
    assert json.loads(disable.calls[0].request.content) == {"document_ids": [DOCUMENT_ID]}


@pytest.mark.parametrize(
    ("status", "code", "retryable"),
    [(429, "rate_limited", True), (503, "server_error", True), (400, "http_error", False)],
)
def test_error_mapping(status: int, code: str, retryable: bool) -> None:
    with respx.mock:
        respx.get(f"{BASE_URL}/datasets/{DATASET_ID}").mock(
            return_value=httpx.Response(status, json={"code": "failure"})
        )
        with pytest.raises(SyncError) as caught:
            _client().validate_dataset()
    assert caught.value.code == code
    assert caught.value.retryable is retryable


class SequenceIndexClient:
    def __init__(self, results: list[IndexResult]) -> None:
        self.results = results
        self.batches: list[str] = []

    def get_indexing_status(self, batch_id: str) -> IndexResult:
        self.batches.append(batch_id)
        return self.results.pop(0)


def test_index_monitor_polls_the_same_batch_until_completed() -> None:
    from dify_folder_sync.dify.index_monitor import IndexMonitor

    client = SequenceIndexClient(
        [
            IndexResult(DOCUMENT_ID, "batch-1", "waiting", 0, 0),
            IndexResult(DOCUMENT_ID, "batch-1", "indexing", 1, 2),
            IndexResult(DOCUMENT_ID, "batch-1", "completed", 2, 2),
        ]
    )
    clock = [0.0]

    def sleep(seconds: float) -> None:
        clock[0] += seconds

    result = IndexMonitor(
        client, poll_seconds=1, timeout_seconds=10, monotonic=lambda: clock[0], sleep=sleep
    ).wait_until_finished(DOCUMENT_ID, "batch-1")
    assert result.status == "completed"
    assert client.batches == ["batch-1", "batch-1", "batch-1"]


def test_index_monitor_distinguishes_failure_timeout_and_stop() -> None:
    from dify_folder_sync.dify.index_monitor import IndexMonitor

    failure = IndexResult(
        DOCUMENT_ID,
        "batch-1",
        "error",
        0,
        1,
        SyncError("index_failed", "failed", "index", True),
    )
    assert (
        IndexMonitor(SequenceIndexClient([failure]), poll_seconds=1, timeout_seconds=1)
        .wait_until_finished(DOCUMENT_ID, "batch-1")
        .error
        is not None
    )

    waiting = IndexResult(DOCUMENT_ID, "batch-1", "waiting", 0, 0)
    with pytest.raises(SyncError, match="index_timeout"):
        IndexMonitor(
            SequenceIndexClient([waiting, waiting]),
            poll_seconds=1,
            timeout_seconds=0,
            monotonic=lambda: 1.0,
            sleep=lambda _seconds: None,
        ).wait_until_finished(DOCUMENT_ID, "batch-1")

    stopped = threading.Event()
    stopped.set()
    with pytest.raises(SyncError, match="service_stopping"):
        IndexMonitor(
            SequenceIndexClient([waiting]), poll_seconds=1, timeout_seconds=1, stop_event=stopped
        ).wait_until_finished(DOCUMENT_ID, "batch-1")

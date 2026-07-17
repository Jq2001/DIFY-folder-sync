from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class DifyResponseModel(BaseModel):
    model_config = ConfigDict(extra="ignore")


class DatasetResponse(DifyResponseModel):
    id: str
    document_count: int = 0
    indexing_technique: str | None
    embedding_available: bool = True


class DocumentMetadataResponse(DifyResponseModel):
    id: str
    name: str
    type: str
    value: str | int | float | bool | None = None


class DocumentResponse(DifyResponseModel):
    id: str
    name: str
    batch: str | None = None
    enabled: bool | None = None
    indexing_status: str | None = None
    doc_metadata: list[DocumentMetadataResponse] = Field(default_factory=list)


class DocumentBatchResponse(DifyResponseModel):
    document: DocumentResponse
    batch: str


class IndexingStatusItem(DifyResponseModel):
    id: str
    indexing_status: str
    completed_segments: int | None = 0
    total_segments: int | None = 0
    error: str | None = None


class IndexingStatusResponse(DifyResponseModel):
    data: list[IndexingStatusItem]


class MetadataFieldResponse(DifyResponseModel):
    id: str
    name: str
    type: str
    count: int = 0


class MetadataListResponse(DifyResponseModel):
    doc_metadata: list[MetadataFieldResponse]
    built_in_field_enabled: bool = False


class DocumentListResponse(DifyResponseModel):
    data: list[DocumentResponse]
    has_more: bool
    limit: int
    total: int
    page: int


class SimpleResultResponse(DifyResponseModel):
    result: str


__all__ = [
    "DatasetResponse",
    "DocumentBatchResponse",
    "DocumentListResponse",
    "DocumentMetadataResponse",
    "DocumentResponse",
    "IndexingStatusItem",
    "IndexingStatusResponse",
    "MetadataFieldResponse",
    "MetadataListResponse",
    "SimpleResultResponse",
]

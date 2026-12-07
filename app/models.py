"""Pydantic request/response schemas.

The prepare endpoint tolerates the common field names used by build-line
callers (``line`` / ``line_id`` / ``build_line``, ``commit`` / ``sha``,
``dir`` / ``directory`` / ``path`` ...).
"""

from __future__ import annotations

import re
from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .gitops import InvalidTargetPath, normalize_target_path

LINE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
SHA_RE = re.compile(r"^[0-9a-fA-F]{4,40}$")

LINE_KEYS = ("line_id", "line", "build_line", "buildline", "buildLine", "lineId", "line_id_")
SHA_KEYS = ("sha", "commit", "commit_sha", "commitSha", "commit_id", "commitId", "revision", "rev")
PATH_KEYS = (
    "path",
    "directory",
    "dir",
    "target_path",
    "targetPath",
    "component_path",
    "componentPath",
    "component",
    "subdir",
    "folder",
)
DELAY_KEYS = ("delay_seconds", "delaySeconds", "delay", "processing_delay_seconds")
REQUEST_ID_KEYS = ("request_id", "requestId", "idempotency_key", "idempotencyKey")
WAIT_KEYS = ("wait", "wait_for_completion", "synchronous")
RECLAIM_ID_KEYS = ("job_ids", "jobIds", "job_id_list", "jobs", "ids")
RECLAIM_JOB_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")


def _first_present(data: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        if key in data and data[key] is not None:
            return data[key]
    return None


class PrepareRequest(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    line_id: str = Field(..., description="Build line identifier; filesystem-safe")
    sha: str = Field(..., description="Commit SHA (full or abbreviated) in the source monorepo")
    path: str = Field("", description="Repo-relative component directory, e.g. components/web-app")
    delay_seconds: float = Field(
        0.0,
        ge=0,
        le=300,
        description="Test/demo knob: artificially delay processing to exercise ordering",
    )
    request_id: Optional[str] = Field(None, max_length=128)
    wait: bool = Field(False, description="Block until the job reaches a terminal state (up to wait_timeout)")
    wait_timeout: float = Field(120.0, ge=1, le=600)

    @model_validator(mode="before")
    @classmethod
    def _accept_aliases(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        out = dict(data)
        if not out.get("line_id"):
            out["line_id"] = _first_present(data, LINE_KEYS)
        if not out.get("sha"):
            out["sha"] = _first_present(data, SHA_KEYS)
        if "path" not in out or out.get("path") is None:
            out["path"] = _first_present(data, PATH_KEYS) or ""
        if "delay_seconds" not in out or out.get("delay_seconds") is None:
            out["delay_seconds"] = _first_present(data, DELAY_KEYS) or 0
        if not out.get("request_id"):
            out["request_id"] = _first_present(data, REQUEST_ID_KEYS)
        if "wait" not in out:
            wait_val = _first_present(data, WAIT_KEYS)
            if isinstance(wait_val, str):
                out["wait"] = wait_val.lower() in ("1", "true", "yes", "on")
            else:
                out["wait"] = bool(wait_val) if wait_val is not None else False
        return out

    @field_validator("line_id")
    @classmethod
    def _validate_line_id(cls, value: str) -> str:
        value = str(value).strip()
        if not LINE_ID_RE.fullmatch(value):
            raise ValueError(
                "line_id must be 1-128 chars: letters/digits, starting alphanumeric, "
                "may contain . _ -"
            )
        return value

    @field_validator("sha")
    @classmethod
    def _validate_sha(cls, value: str) -> str:
        value = str(value).strip()
        if not SHA_RE.fullmatch(value):
            raise ValueError("sha must be a hexadecimal commit SHA (4-40 hex chars)")
        return value

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str) -> str:
        try:
            return normalize_target_path(value)
        except InvalidTargetPath as exc:
            raise ValueError(str(exc)) from exc

    @field_validator("request_id")
    @classmethod
    def _validate_request_id(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        value = str(value).strip()
        return value or None


class ReclaimRequest(BaseModel):
    """Operator request to reclaim cache blobs not needed by selected jobs."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    job_ids: list[str] = Field(
        ...,
        min_length=1,
        max_length=100,
        description="Successful preparation job IDs whose component versions stay in cache",
    )
    wait: bool = Field(False, description="Block until the reclaim reaches a terminal state")
    wait_timeout: float = Field(300.0, ge=1, le=3600)

    @model_validator(mode="before")
    @classmethod
    def _accept_aliases(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        out = dict(data)
        if not out.get("job_ids"):
            value = _first_present(data, RECLAIM_ID_KEYS)
            if isinstance(value, str):
                value = [value]
            if value is not None:
                out["job_ids"] = value
        if "wait" not in out:
            wait_val = _first_present(data, WAIT_KEYS)
            if isinstance(wait_val, str):
                out["wait"] = wait_val.lower() in ("1", "true", "yes", "on")
            else:
                out["wait"] = bool(wait_val) if wait_val is not None else False
        return out

    @field_validator("job_ids")
    @classmethod
    def _validate_job_ids(cls, value: list[str]) -> list[str]:
        cleaned: list[str] = []
        for raw in value:
            job_id = str(raw).strip()
            if not RECLAIM_JOB_ID_RE.fullmatch(job_id):
                raise ValueError(f"invalid job id: {raw!r}")
            if job_id not in cleaned:
                cleaned.append(job_id)
        if not cleaned:
            raise ValueError("job_ids must contain at least one job id")
        return cleaned


class ErrorResponse(BaseModel):
    error: str
    detail: Optional[str] = None

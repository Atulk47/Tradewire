# =============================================================================
# services/api/problems.py  ·  SERVICE 1 (API)
# WHAT: Error responses in the RFC 7807 "problem details" format — a consistent
#       JSON error shape ({type, title, status, detail, ...}) for every failure
#       (bad input, insufficient funds, rate limited), instead of ad-hoc errors.
# =============================================================================
"""RFC 7807 problem-details errors (spec §6.1: "problem-details JSON everywhere")."""

from __future__ import annotations

from typing import Any

from fastapi import Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

PROBLEM_MEDIA_TYPE = "application/problem+json"


class Problem(Exception):
    """An error that renders as an RFC 7807 problem-details response."""

    def __init__(
        self,
        status: int,
        title: str,
        detail: str | None = None,
        type_: str = "about:blank",
        headers: dict[str, str] | None = None,
        **extra: Any,
    ) -> None:
        super().__init__(detail or title)
        self.status = status
        self.title = title
        self.detail = detail
        self.type = type_
        self.headers = headers or {}
        self.extra = extra

    def to_response(self) -> JSONResponse:
        body: dict[str, Any] = {"type": self.type, "title": self.title, "status": self.status}
        if self.detail is not None:
            body["detail"] = self.detail
        body.update(self.extra)
        return JSONResponse(
            body, status_code=self.status, media_type=PROBLEM_MEDIA_TYPE, headers=self.headers)


async def problem_handler(_: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, Problem)
    return exc.to_response()


async def validation_handler(_: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, RequestValidationError)
    return JSONResponse(
        {
            "type": "about:blank",
            "title": "Invalid request",
            "status": 422,
            "detail": "Request failed validation.",
            "errors": jsonable_encoder(exc.errors()),
        },
        status_code=422,
        media_type=PROBLEM_MEDIA_TYPE,
    )

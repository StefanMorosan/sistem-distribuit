"""Elemente comune ale serviciilor HTTP (increment 2): corelare, deadline, forma erorilor, log-uri.

Orice serviciu FastAPI din sistem apelează `install_http_common(app, logger)`. Astfel:
- fiecare cerere are un `correlationId` (preluat din `X-Correlation-ID` sau generat) întors în răspuns;
- antetul `X-Timeout-Ms` este interpretat ca buget rămas; o cerere sosită deja expirată primește
  504 DEADLINE_EXCEEDED fără să atingă logica serviciului;
- toate erorile au aceeași formă: {"error": {"code", "message", "correlationId", "details"?}};
- fiecare cerere produce un singur eveniment de log `http_request`, fără corpul cererii.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
import uuid
from typing import Any, Optional

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from .deadline import TIMEOUT_HEADER, Deadline
from .logs import StructuredLogger

CORRELATION_HEADER = "X-Correlation-ID"
IDEMPOTENCY_HEADER = "Idempotency-Key"
REPLAYED_HEADER = "Idempotent-Replayed"

_SAFE_ID = re.compile(r"^[A-Za-z0-9._:\-]{1,128}$")


class ErrorDetail(BaseModel):
    field: str
    issue: str


class ErrorInfo(BaseModel):
    code: str
    message: str
    correlationId: Optional[str] = None
    details: Optional[list[ErrorDetail]] = None


class ErrorResponse(BaseModel):
    """Forma unică a erorilor, documentată în OpenAPI pentru fiecare cod de răspuns de eroare."""

    error: ErrorInfo


def header_docs(*, idempotency_required: bool, bearer_auth: bool = False) -> dict:
    """Documentează în OpenAPI antetele transversale. Validarea lor se face în cod (pentru coduri de eroare
    proprii, de ex. 400 IDEMPOTENCY_KEY_REQUIRED în loc de 422 generic), de aceea sunt descrise explicit aici."""
    params = [
        {"name": CORRELATION_HEADER, "in": "header", "required": False,
         "schema": {"type": "string", "pattern": _SAFE_ID.pattern},
         "description": "Propagat în log-uri, mesaje și apelurile următoare. Generat dacă lipsește sau este invalid."},
        {"name": TIMEOUT_HEADER, "in": "header", "required": False,
         "schema": {"type": "integer", "minimum": 0, "maximum": 60000},
         "description": "Bugetul rămas al apelantului, în ms. 0 -> 504 DEADLINE_EXCEEDED fără efect."},
    ]
    if bearer_auth:
        params.append({
            "name": "Authorization", "in": "header", "required": False, "schema": {"type": "string"},
            "description": "`Bearer <token>`. Obligatoriu când serviciul are configurat SDS_PAYMENT_API_TOKEN "
                           "(întotdeauna în mediul containerizat); altfel 401 UNAUTHORIZED.",
        })
    if idempotency_required:
        params.insert(0, {
            "name": IDEMPOTENCY_HEADER, "in": "header", "required": True,
            "schema": {"type": "string", "pattern": _SAFE_ID.pattern},
            "description": "Obligatoriu. Aceeași cheie + același corp -> același răspuns, fără un al doilea efect.",
        })
    return {"parameters": params}


def error_responses(*statuses: int) -> dict:
    return {status: {"model": ErrorResponse} for status in statuses}


class ApiError(Exception):
    """Eroare care face parte din contract: status HTTP + cod stabil + mesaj."""

    def __init__(self, status: int, code: str, message: str, *, headers: Optional[dict] = None) -> None:
        super().__init__(f"{code}: {message}")
        self.status = status
        self.code = code
        self.message = message
        self.headers = headers or {}


def is_safe_id(value: Optional[str]) -> bool:
    return value is not None and bool(_SAFE_ID.match(value))


def new_correlation_id() -> str:
    return f"corr-{uuid.uuid4()}"


def require_idempotency_key(value: Optional[str]) -> str:
    if value is None or not value.strip():
        raise ApiError(400, "IDEMPOTENCY_KEY_REQUIRED", f"antetul {IDEMPOTENCY_HEADER} este obligatoriu")
    if not is_safe_id(value):
        raise ApiError(400, "INVALID_IDEMPOTENCY_KEY", "cheia: 1-128 caractere din [A-Za-z0-9._:-]")
    return value


def request_hash(data: dict) -> str:
    """Amprenta cererii, pentru a detecta reutilizarea unei chei de idempotență cu alt conținut."""
    canonical = json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def error_body(code: str, message: str, correlation_id: Optional[str], details: Optional[list] = None) -> dict:
    error: dict[str, Any] = {"code": code, "message": message, "correlationId": correlation_id}
    if details:
        error["details"] = details
    return {"error": error}


def error_response(status: int, code: str, message: str, correlation_id: Optional[str],
                   *, details: Optional[list] = None, headers: Optional[dict] = None) -> JSONResponse:
    return JSONResponse(status_code=status, content=error_body(code, message, correlation_id, details), headers=headers)


def correlation_id_of(request: Request) -> str:
    return getattr(request.state, "correlation_id", None) or new_correlation_id()


def deadline_of(request: Request) -> Optional[Deadline]:
    return getattr(request.state, "deadline", None)


def install_http_common(app: FastAPI, logger: StructuredLogger) -> None:
    @app.exception_handler(ApiError)
    async def _api_error(request: Request, exc: ApiError) -> JSONResponse:
        return error_response(exc.status, exc.code, exc.message, correlation_id_of(request), headers=exc.headers)

    @app.exception_handler(RequestValidationError)
    async def _validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        # Nu întoarcem valorile primite (`input`): pot conține date sensibile.
        details = [
            {"field": ".".join(str(p) for p in err.get("loc", ())[1:]) or "body", "issue": err.get("type", "invalid")}
            for err in exc.errors()
        ]
        return error_response(422, "INVALID_REQUEST", "cererea nu respectă contractul", correlation_id_of(request),
                              details=details)

    @app.middleware("http")
    async def _correlation_and_deadline(request: Request, call_next):
        started = time.monotonic()
        incoming = request.headers.get(CORRELATION_HEADER)
        cid = incoming if is_safe_id(incoming) else new_correlation_id()
        request.state.correlation_id = cid
        error_code = None
        try:
            request.state.deadline = Deadline.from_header(request.headers.get(TIMEOUT_HEADER))
        except ValueError as exc:
            response = error_response(400, "INVALID_TIMEOUT", str(exc), cid)
            error_code = "INVALID_TIMEOUT"
        else:
            deadline = request.state.deadline
            if deadline is not None and deadline.expired:
                response = error_response(504, "DEADLINE_EXCEEDED", "bugetul de timp al cererii era deja epuizat", cid)
                error_code = "DEADLINE_EXCEEDED"
            else:
                try:
                    response = await call_next(request)
                except Exception as exc:  # noqa: BLE001 - orice eroare neprevăzută devine 500 cu formă de contract
                    response = error_response(500, "INTERNAL_ERROR", "eroare internă", cid)
                    error_code = f"INTERNAL_ERROR:{type(exc).__name__}"
        response.headers[CORRELATION_HEADER] = cid
        status = response.status_code
        # Sondele de sănătate rulează la câteva secunde: la INFO ar îneca log-urile utile.
        if request.url.path.startswith("/health/"):
            level = "DEBUG" if status < 500 else "WARNING"
        else:
            level = "INFO" if status < 500 else "ERROR"
        logger.event(
            "http_request",
            level=level,
            correlation_id=cid,
            request_id=request.headers.get(IDEMPOTENCY_HEADER) if is_safe_id(request.headers.get(IDEMPOTENCY_HEADER)) else None,
            result=str(status),
            duration_ms=(time.monotonic() - started) * 1000,
            error_code=error_code,
            method=request.method,
            path=request.url.path,
            httpStatus=status,
            replayed=response.headers.get(REPLAYED_HEADER) == "true",
        )
        return response

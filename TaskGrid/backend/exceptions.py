"""Domain errors and a stable JSON error envelope."""

import logging
from http import HTTPStatus
from typing import Annotated

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from pymongo.errors import DuplicateKeyError, PyMongoError
from starlette.exceptions import HTTPException

logger = logging.getLogger(__name__)


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


class InvalidInput(ApiError):
    def __init__(self, message: str) -> None:
        super().__init__(422, "validation_error", message)


class NotFound(ApiError):
    def __init__(self, message: str) -> None:
        super().__init__(404, "not_found", message)


class Conflict(ApiError):
    def __init__(self, message: str) -> None:
        super().__init__(409, "conflict", message)


class StoreUnavailable(ApiError):
    def __init__(self) -> None:
        super().__init__(
            503, "database_unavailable", "MongoDB is temporarily unavailable"
        )


class ValidationIssue(BaseModel):
    field: str
    message: str
    type: str


class ErrorDetail(BaseModel):
    code: str
    message: str
    issues: Annotated[list[ValidationIssue], Field(default_factory=list)]


class ErrorResponse(BaseModel):
    error: ErrorDetail


def install_error_handlers(app: FastAPI) -> None:
    def render(
        status: int, code: str, message: str, *, issues=None, headers=None
    ) -> JSONResponse:
        data = ErrorResponse(
            error=ErrorDetail(code=code, message=message, issues=issues or [])
        )
        return JSONResponse(
            data.model_dump(mode="json"), status_code=status, headers=headers
        )

    @app.exception_handler(ApiError)
    async def domain_error(_request: Request, exc: ApiError) -> JSONResponse:
        return render(exc.status, exc.code, exc.message)

    @app.exception_handler(RequestValidationError)
    async def validation_error(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        issues = [
            ValidationIssue(
                field=".".join(map(str, error["loc"])),
                message=error["msg"],
                type=error["type"],
            )
            for error in exc.errors()
        ]
        return render(
            422, "validation_error", "Request validation failed", issues=issues
        )

    @app.exception_handler(HTTPException)
    async def http_error(_request: Request, exc: HTTPException) -> JSONResponse:
        try:
            status = HTTPStatus(exc.status_code)
            code = status.name.lower()
            fallback = status.phrase
        except ValueError:
            code, fallback = "http_error", "Request failed"
        return render(
            exc.status_code,
            code,
            exc.detail if isinstance(exc.detail, str) else fallback,
            headers=exc.headers,
        )

    @app.exception_handler(DuplicateKeyError)
    async def duplicate(_request: Request, _exc: DuplicateKeyError) -> JSONResponse:
        return render(409, "conflict", "A record with that identity already exists")

    @app.exception_handler(PyMongoError)
    async def mongo_error(_request: Request, exc: PyMongoError) -> JSONResponse:
        logger.warning("Database request failed (%s)", type(exc).__name__)
        error = StoreUnavailable()
        return render(error.status, error.code, error.message)

    @app.exception_handler(Exception)
    async def unexpected(_request: Request, exc: Exception) -> JSONResponse:
        logger.error("Unexpected API failure (%s)", type(exc).__name__)
        return render(500, "internal_error", "An unexpected error occurred")

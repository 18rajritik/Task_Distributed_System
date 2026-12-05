"""Validated keyset pagination shared by repositories."""

import base64
import binascii
from typing import Annotated

from pydantic import BaseModel, Field, ValidationError

from ..exceptions import InvalidInput
from ..utils.datetime_utils import UtcDatetime


class Page[T](BaseModel):
    items: list[T]
    next_cursor: str | None = None


class PageParams(BaseModel):
    limit: Annotated[int, Field(ge=1, le=100)] = 50
    cursor: Annotated[str, Field(min_length=1, max_length=512)] | None = None


class Cursor(BaseModel):
    created_at: UtcDatetime
    identifier: str

    def encode(self) -> str:
        return (
            base64.urlsafe_b64encode(self.model_dump_json().encode())
            .decode()
            .rstrip("=")
        )

    @classmethod
    def decode(cls, token: str) -> "Cursor":
        try:
            data = base64.b64decode(
                token + "=" * (-len(token) % 4), altchars=b"-_", validate=True
            )
            return cls.model_validate_json(data)
        except (binascii.Error, ValueError, ValidationError) as exc:
            raise InvalidInput("Invalid pagination cursor") from exc

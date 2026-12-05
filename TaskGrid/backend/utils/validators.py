"""Validation shared by configuration and data contracts."""

from urllib.parse import urlsplit

from pydantic import BeforeValidator


def _parse_origins(value: object) -> object:
    if isinstance(value, str):
        value = [origin.strip() for origin in value.split(",") if origin.strip()]
    if isinstance(value, list):
        for origin in value:
            if not isinstance(origin, str):
                raise ValueError("CORS origins must be strings")  # noqa: TRY004
            url = urlsplit(origin)
            if (
                url.scheme not in {"http", "https"}
                or not url.hostname
                or url.username
                or url.password
                or url.path
                or url.query
                or url.fragment
                or url.port == 0
                or any(char.isspace() for char in origin)
                or origin.endswith(":")
            ):
                raise ValueError("CORS origins must be HTTP(S) origins without paths")
    return value


parse_origins = BeforeValidator(_parse_origins)

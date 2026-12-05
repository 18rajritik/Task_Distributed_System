"""Deterministic, bounded computational functions."""

from hashlib import sha256 as sha256_digest
from math import factorial as factorial_value
from math import isqrt
from time import sleep

from billiard.exceptions import SoftTimeLimitExceeded


def is_retryable(error: Exception) -> bool:
    """Timeouts and interrupted I/O may succeed on a fresh attempt."""
    return isinstance(error, (SoftTimeLimitExceeded, TimeoutError, ConnectionError))


def prime_count(limit: int) -> int:
    candidates = bytearray(b"\x01") * (limit + 1)
    candidates[:2] = b"\x00\x00"
    for prime in range(2, isqrt(limit) + 1):
        if candidates[prime]:
            start = prime * prime
            candidates[start::prime] = bytes((limit - start) // prime + 1)
    return sum(candidates)


def fibonacci(n: int) -> int | str:
    current, following = 0, 1
    for _ in range(n):
        current, following = following, current + following
    return current if current <= (1 << 53) - 1 else str(current)


def factorial(n: int) -> str:
    return str(factorial_value(n))


def array_sort(values: list[int]) -> list[int]:
    return sorted(values)


def matrix_multiply(left: list[list[int]], right: list[list[int]]) -> list[list[int]]:
    columns = list(zip(*right, strict=True))
    return [
        [sum(a * b for a, b in zip(row, column, strict=True)) for column in columns]
        for row in left
    ]


def sha256(text: str) -> str:
    return sha256_digest(text.encode("utf-8")).hexdigest()


def delay(milliseconds: int) -> dict[str, int]:
    sleep(milliseconds / 1000)
    return {"milliseconds": milliseconds}

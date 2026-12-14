from dataclasses import dataclass
from datetime import datetime
from typing import Literal


@dataclass(frozen=True, slots=True)
class Claims:
    sub: str
    scopes: frozenset[str]
    token_type: Literal["user", "service"]
    jti: str
    exp: datetime


class InvalidToken(Exception):
    """Raised for every token verification failure; ``reason`` is for logs only."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason

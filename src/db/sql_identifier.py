"""Validated interpolation of SQL identifiers.

SQL bind parameters carry values, never table or column names. Every
identifier that reaches an f-string must therefore be proven to be a plain
name first. This module is the single place that decides what "plain" means,
so a query site does not have to invent its own regular expression.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

_PLAIN_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class UnsafeIdentifierError(ValueError):
    """Raised when an identifier is not a plain SQL name."""


def is_plain_identifier(identifier: object) -> bool:
    """Return whether ``identifier`` is a plain SQL name."""
    return isinstance(identifier, str) and bool(_PLAIN_IDENTIFIER.fullmatch(identifier))


def validate_identifier(identifier: str) -> str:
    """Return ``identifier`` when it is a plain SQL name, else raise."""
    if not is_plain_identifier(identifier):
        msg = f"unsafe SQL identifier: {identifier!r}"
        raise UnsafeIdentifierError(msg)
    return identifier


def quote_identifier(identifier: str) -> str:
    """Validate and double-quote one SQL identifier."""
    return f'"{validate_identifier(identifier)}"'


def quote_identifiers(identifiers: Iterable[str]) -> str:
    """Validate and quote identifiers as a comma-separated list."""
    return ", ".join(quote_identifier(identifier) for identifier in identifiers)

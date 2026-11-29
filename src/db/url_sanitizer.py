"""Credential-safe database URL formatting for logs and diagnostics."""

from __future__ import annotations

from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import SQLAlchemyError

UNPARSEABLE_DATABASE_URL = "<unparseable database URL>"
EMPTY_DATABASE_URL = "<empty>"


def sanitize_database_url(url: str | None, *, credential_placeholder: str | None = None) -> str:
    """Return a log-safe database target with credentials and query params removed.

    Keeping credentials and query parameters out of logs prevents leaking
    passwords, tokens, or connection options into CI, container, or scheduler
    log streams while preserving the dialect, host, port, and database name for
    diagnostics.
    """
    if not url or not str(url).strip():
        return EMPTY_DATABASE_URL
    try:
        parsed = make_url(str(url).strip())
        if parsed.get_backend_name() == "sqlite":
            db = parsed.database or ""
            return f"{parsed.drivername}:///{db}" if db else f"{parsed.drivername}://"
        sanitized = URL.create(
            drivername=parsed.drivername,
            host=parsed.host,
            port=parsed.port,
            database=parsed.database,
        ).render_as_string(hide_password=True)
    except ValueError, TypeError, SQLAlchemyError:
        return UNPARSEABLE_DATABASE_URL

    if credential_placeholder and (parsed.username is not None or parsed.password is not None):
        scheme, sep, rest = sanitized.partition("://")
        if sep:
            return f"{scheme}://{credential_placeholder}@{rest}"
    return sanitized

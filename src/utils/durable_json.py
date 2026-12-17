"""Durable JSON documents shared by the state ledger and the repair ledger.

Both ledgers live *outside* the database on purpose: a ledger stored in the
database it describes cannot witness that database being restored to an older
snapshot. Keeping the evidence elsewhere is only useful if writing it is
crash-safe, so this module provides the small set of primitives both need:

* :class:`FileLock` -- a cross-process exclusive lock (``flock`` on POSIX,
  ``msvcrt.locking`` on Windows) so two writers cannot interleave.
* :func:`atomic_write_json` -- write to a sibling temp file, ``fsync`` the
  file, ``os.replace`` it into place, then ``fsync`` the directory. A crash
  leaves either the old document or the new one, never a torn file.
* :func:`read_json_strict` -- read and parse, raising instead of returning
  ``None``/``{}``. A corrupted ledger must stop the caller, because the
  tempting fallback (re-initialise from the current database) is exactly how
  a rollback gets adopted as the new truth.
* :func:`payload_checksum` -- a self-describing digest embedded in each
  document so corruption is detected without trusting the file's shape.

Nothing here touches the database.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
import time
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, Self

if TYPE_CHECKING:
    from collections.abc import Iterator

try:  # POSIX
    import fcntl
except ImportError:  # pragma: no cover - exercised on the Windows host
    fcntl = None  # type: ignore[assignment]

try:  # Windows
    import msvcrt
except ImportError:  # pragma: no cover - exercised on POSIX
    msvcrt = None  # type: ignore[assignment]

DEFAULT_LOCK_TIMEOUT_SECONDS = 10.0
_POLL_INTERVAL_SECONDS = 0.05
_LOCK_PROBE_BYTES = 1


class DurableJsonError(RuntimeError):
    """A ledger document could not be read, parsed, or written safely."""


class LedgerLockTimeoutError(DurableJsonError):
    """The writer lock was held longer than the caller's timeout."""


class _HeldLocks(threading.local):
    """Depth of the locks this thread holds, keyed by resolved path.

    A single logical lock can be acquired twice in one call chain -- the repair
    ledger holds the run lock while each state transition saves the document
    under the same lock. Reentrancy is tracked per thread because another
    thread must still block on ``flock``.
    """

    def __init__(self) -> None:
        self.depth: dict[str, int] = {}
        self.handles: dict[str, object] = {}


_held = _HeldLocks()


class FileLock:
    """Exclusive cross-process lock backed by a file, reentrant per thread.

    The lock is advisory but honoured by every caller in this repository, which
    is the property that matters: the ledgers are written only through this
    module. Reentrant acquisition in the same thread increments a depth counter
    instead of opening a second lock that would deadlock against itself.
    """

    def __init__(self, path: Path | str, *, timeout: float = DEFAULT_LOCK_TIMEOUT_SECONDS) -> None:
        """Create a lock for ``path``.

        Args:
            path: Lock file path. Created (and its parent directory) when
                acquired.
            timeout: Seconds to wait before raising :class:`LedgerLockTimeoutError`.

        """
        self.path = Path(path)
        self.timeout = timeout
        self._handle: Any = None

    @property
    def _key(self) -> str:
        """Return the identity of this lock in the thread-local registry."""
        return str(self.path.resolve())

    def __enter__(self) -> Self:
        """Acquire the lock, waiting up to ``timeout`` seconds."""
        self.acquire()
        return self

    def __exit__(self, *exc_info: object) -> None:
        """Release the lock, ignoring a double release."""
        self.release()

    def acquire(self) -> None:
        """Acquire the lock or raise :class:`LedgerLockTimeoutError`."""
        key = self._key
        if key in _held.depth:
            _held.depth[key] += 1
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        handle = self.path.open("a+b")
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                _try_lock(handle)
            except OSError:
                if time.monotonic() >= deadline:
                    handle.close()
                    msg = f"timed out after {self.timeout:.1f}s waiting for {self.path}"
                    raise LedgerLockTimeoutError(msg) from None
                time.sleep(_POLL_INTERVAL_SECONDS)
                continue
            self._handle = handle
            _held.depth[key] = 1
            _held.handles[key] = handle
            return

    def release(self) -> None:
        """Release one level of the lock if this thread holds it."""
        key = self._key
        depth = _held.depth.get(key)
        if depth is None:
            return
        if depth > 1:
            _held.depth[key] = depth - 1
            return
        del _held.depth[key]
        handle = _held.handles.pop(key)
        with suppress(OSError):
            _unlock(handle)  # type: ignore[arg-type]
        handle.close()  # type: ignore[attr-defined]
        self._handle = None


def _try_lock(handle: IO[bytes]) -> None:
    """Take one non-blocking exclusive lock on ``handle`` or raise ``OSError``."""
    if fcntl is not None:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return
    if msvcrt is not None:  # pragma: no cover - exercised on the Windows host
        handle.seek(0)
        if handle.read(_LOCK_PROBE_BYTES) == b"":
            handle.write(b"\0")
            handle.flush()
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, _LOCK_PROBE_BYTES)
        return
    msg = "no file-locking primitive is available on this platform"
    raise DurableJsonError(msg)


def _unlock(handle: IO[bytes]) -> None:
    """Release the lock held on ``handle``."""
    if fcntl is not None:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    elif msvcrt is not None:  # pragma: no cover - exercised on the Windows host
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, _LOCK_PROBE_BYTES)


def canonical_json(payload: object) -> str:
    """Return a stable JSON rendering used for checksums and equality.

    Sorted keys and fixed separators make the digest independent of dict
    insertion order, which is what lets a checksum survive a round trip.
    """
    return json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def payload_checksum(payload: dict[str, Any], *, exclude: tuple[str, ...] = ("checksum",)) -> str:
    """Return the SHA-256 of ``payload`` with the named top-level keys removed.

    The checksum field itself is excluded, otherwise the digest would depend on
    its own value.
    """
    body = {key: value for key, value in payload.items() if key not in exclude}
    return hashlib.sha256(canonical_json(body).encode("utf-8")).hexdigest()


def atomic_write_json(path: Path | str, payload: dict[str, Any]) -> str:
    """Write ``payload`` to ``path`` atomically and return the file's SHA-256.

    The write is atomic but not serialised: callers that read-modify-write a
    document hold :class:`FileLock` around the whole sequence.

    Args:
        path: Destination document.
        payload: JSON-serialisable mapping.

    Returns:
        Hex SHA-256 of the exact bytes written, so a caller can record the
        document digest in a manifest without re-reading the file.

    """
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    raw = (json.dumps(payload, sort_keys=True, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    handle, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=target.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(handle, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        tmp_path.replace(target)
        _fsync_directory(target.parent)
    except BaseException:
        with suppress(OSError):
            tmp_path.unlink()
        raise
    return hashlib.sha256(raw).hexdigest()


def _fsync_directory(directory: Path) -> None:
    """Persist a rename by syncing the directory entry (POSIX only)."""
    if os.name != "posix":  # pragma: no cover - Windows has no directory fsync
        return
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def read_json_strict(path: Path | str) -> dict[str, Any]:
    """Read and parse a JSON object, raising :class:`DurableJsonError` on any problem.

    Args:
        path: Document to read.

    Returns:
        The parsed mapping.

    Raises:
        DurableJsonError: The file is missing, unreadable, not JSON, or not an
            object. Callers must not substitute a default document.

    """
    target = Path(path)
    try:
        raw = target.read_text(encoding="utf-8")
    except OSError as exc:
        msg = f"cannot read ledger document {target}: {exc}"
        raise DurableJsonError(msg) from exc
    try:
        payload = json.loads(raw)
    except ValueError as exc:
        msg = f"ledger document {target} is not valid JSON: {exc}"
        raise DurableJsonError(msg) from exc
    if not isinstance(payload, dict):
        msg = f"ledger document {target} is not a JSON object"
        raise DurableJsonError(msg)
    return payload


@contextmanager
def locked_document(path: Path | str, *, timeout: float = DEFAULT_LOCK_TIMEOUT_SECONDS) -> Iterator[None]:
    """Yield while holding the writer lock for ``path``.

    Convenience context manager for callers that only need exclusion around a
    read-modify-write sequence.
    """
    with FileLock(Path(path).with_suffix(Path(path).suffix + ".lock"), timeout=timeout):
        yield

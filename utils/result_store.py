import os
import stat
import tempfile
import threading
from typing import Any, Optional


def atomic_write_text(path: str, content: str) -> None:
    """Atomically write ``content`` to ``path``.

    The new content is written to a temporary file in the *same directory*,
    flushed and ``fsync``-ed, then moved into place with ``os.replace``.  A
    crash or exception before the rename leaves the previous file untouched and
    removes the partial temporary file.  When ``path`` already exists its
    permission bits are preserved; new files default to ``0o644``.
    """
    target_dir = os.path.dirname(path) or "."
    os.makedirs(target_dir, exist_ok=True)
    existing_mode = None
    try:
        if os.path.exists(path):
            existing_mode = stat.S_IMODE(os.stat(path).st_mode)
    except OSError:
        existing_mode = None
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            delete=False,
            dir=target_dir,
            prefix=os.path.basename(path) + ".tmp.",
        ) as tmpf:
            tmp_path = tmpf.name
            tmpf.write(content)
            tmpf.flush()
            try:
                os.fsync(tmpf.fileno())
            except OSError:
                pass
        if existing_mode is not None:
            try:
                os.chmod(tmp_path, existing_mode)
            except OSError:
                pass
        else:
            try:
                os.chmod(tmp_path, 0o644)
            except OSError:
                pass
        os.replace(tmp_path, path)
        tmp_path = None
    finally:
        if tmp_path is not None:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


class _ResultStore:
    def __init__(self):
        self._lock = threading.RLock()
        self._contents: dict[str, str] = {}
        self._stale: dict[str, bool] = {}
        self._data: Any = None

    def store(self, path: str, content: str, *, stale: bool = False) -> None:
        """Store rendered content for ``path``.

        ``stale`` records that the content is last-known-good output kept
        while a newer scan is unavailable.  Existing callers omitting it get
        fresh (non-stale) entries, as before.
        """
        with self._lock:
            self._contents[path] = content
            self._stale[path] = bool(stale)

    def get(self, path: str) -> Optional[str]:
        with self._lock:
            return self._contents.get(path)

    def get_with_status(self, path: str) -> tuple[Optional[str], bool]:
        """Return ``(content, stale)`` for ``path``."""
        with self._lock:
            return self._contents.get(path), bool(self._stale.get(path, False))

    def get_stale(self, path: str) -> bool:
        with self._lock:
            return bool(self._stale.get(path, False))

    def set_stale(self, path: str, stale: bool = True) -> None:
        with self._lock:
            self._stale[path] = bool(stale)

    def store_file(self, path: str, content: str, *, stale: bool = False) -> None:
        """Persist ``content`` to ``path`` atomically and cache it in memory."""
        atomic_write_text(path, content)
        self.store(path, content, stale=stale)

    def store_data(self, data: Any) -> None:
        with self._lock:
            self._data = data

    def get_data(self) -> Any:
        with self._lock:
            return self._data

    def clear(self) -> None:
        with self._lock:
            self._contents.clear()
            self._stale.clear()
            self._data = None


result_store = _ResultStore()

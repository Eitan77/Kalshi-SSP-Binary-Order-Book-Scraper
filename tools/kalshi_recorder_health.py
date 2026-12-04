"""Small shared durability and single-worker helpers for the local recorder."""
import json
import os
import time
from pathlib import Path


def atomic_json(path, value):
    path = Path(path)
    temporary = path.with_name(path.name + f".{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8") as file:
        json.dump(value, file, separators=(",", ":"))
        file.flush()
        os.fsync(file.fileno())
    # Windows readers can briefly deny replacement while holding a JSON file.
    # Retry the atomic rename before treating that transient sharing violation
    # as a recorder failure. The previous complete JSON remains readable.
    for attempt in range(8):
        try:
            os.replace(temporary, path)
            break
        except PermissionError:
            if attempt == 7:
                raise
            time.sleep(min(.01 * 2**attempt, .1))


class WorkerLock:
    """OS lock survives a leftover filename but releases if its owner crashes."""
    def __init__(self, path):
        self.file = Path(path).open("a+b")
        if os.fstat(self.file.fileno()).st_size == 0:
            self.file.write(b"0")
            self.file.flush()
        self.file.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.file.close()
            raise RuntimeError(f"Another worker owns {path}") from None

    def close(self):
        self.file.close()

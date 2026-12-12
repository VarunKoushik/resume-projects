"""JSON persistence layer (atomic writes, thread-safe)."""
import json
import os
import tempfile
import threading


class JsonStore:
    def __init__(self, path):
        self.path = path
        self.lock = threading.RLock()  # services hold this across read-modify-write
        self.data = {"payments": {}, "events": []}
        if os.path.exists(path):
            with open(path) as f:
                self.data = json.load(f)

    def save(self):
        """Write to a temp file then rename, so a crash never leaves a half-written file."""
        with self.lock:
            directory = os.path.dirname(os.path.abspath(self.path))
            fd, tmp = tempfile.mkstemp(dir=directory)
            with os.fdopen(fd, "w") as f:
                json.dump(self.data, f, indent=2)
            os.replace(tmp, self.path)

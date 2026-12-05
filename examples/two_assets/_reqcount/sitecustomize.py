"""Count bucket requests in every process of a smoke run (put this directory on PYTHONPATH).

Python imports ``sitecustomize`` at start-up, so this patch reaches the ``dagster job execute``
process and every step worker the multiprocess executor spawns. Each HTTP request to the GCS
API (or the emulator) appends one line ``<pid> <method> <kind>`` to $SMOKE_REQUEST_LOG, where
kind is upload, download, list, delete or other. Token refreshes and other hosts are ignored.
"""

import os

_log = os.environ.get("SMOKE_REQUEST_LOG")
if _log:
    import requests
    from urllib.parse import urlparse

    _emulator = urlparse(os.environ.get("STORAGE_EMULATOR_HOST", "")).netloc
    _send = requests.Session.send

    def _kind(method: str, url) -> str:
        if "/upload/" in url.path:
            return "upload"
        if "alt=media" in url.query or "/download/" in url.path:
            return "download"
        if method == "DELETE":
            return "delete"
        if method == "GET" and url.path.rstrip("/").endswith("/o"):
            return "list"
        return "other"

    def send(self, request, **kwargs):
        url = urlparse(request.url)
        if url.netloc in ("storage.googleapis.com", _emulator):
            line = f"{os.getpid()} {request.method} {_kind(request.method, url)}\n"
            fd = os.open(_log, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
            try:
                os.write(fd, line.encode())
            finally:
                os.close(fd)
        return _send(self, request, **kwargs)

    requests.Session.send = send

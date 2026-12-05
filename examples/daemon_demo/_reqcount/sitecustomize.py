"""Count bucket requests by process role (put this directory on PYTHONPATH).

Each HTTP request to the GCS API (or the emulator) appends ``<pid> <role> <method> <kind>`` to
$DEMO_REQUEST_LOG. role is webserver, daemon, codeserver, run or other, from the process's argv; kind
is upload, download, list, delete or other.
"""

import os
import sys

_log = os.environ.get("DEMO_REQUEST_LOG")
if _log:
    from urllib.parse import urlparse

    import requests

    argv = " ".join(sys.argv)
    # Runs launched by the default run launcher start in a multiprocessing child of the code
    # server, so their argv names multiprocessing rather than a dagster command.
    if "execute_run" in argv or "execute_step" in argv or "multiprocessing" in argv:
        _role = "run"
    elif "grpc" in argv:
        _role = "codeserver"
    elif "dagster-daemon" in argv:
        _role = "daemon"
    elif "dagster-webserver" in argv:
        _role = "webserver"
    else:
        _role = "other"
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
            line = f"{os.getpid()} {_role} {request.method} {_kind(request.method, url)}\n"
            fd = os.open(_log, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
            try:
                os.write(fd, line.encode())
            finally:
                os.close(fd)
        return _send(self, request, **kwargs)

    requests.Session.send = send

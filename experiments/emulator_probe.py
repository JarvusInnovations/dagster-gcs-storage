"""Probe whether the GCS emulator honours the precondition semantics this backend relies on.

Run with the emulator up (see README):

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/emulator_probe.py

Each check prints PASS or FAIL. Exit code is the number of failures.
"""

import os
import sys
import uuid

from google.api_core import exceptions as gexc
from google.auth.credentials import AnonymousCredentials
from google.cloud import storage

failures = 0


def check(name: str, ok: bool, detail: str = "") -> None:
    global failures
    if not ok:
        failures += 1
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")


def main() -> int:
    assert os.environ.get("STORAGE_EMULATOR_HOST"), "set STORAGE_EMULATOR_HOST"
    client = storage.Client(project="test", credentials=AnonymousCredentials())
    bucket_name = f"probe-{uuid.uuid4().hex[:8]}"
    bucket = client.create_bucket(bucket_name)

    blob = bucket.blob("counter")
    blob.upload_from_string(b"1", if_generation_match=0)
    gen1 = blob.generation
    check("create returns generation", isinstance(gen1, int) and gen1 > 0, f"gen={gen1}")

    try:
        bucket.blob("counter").upload_from_string(b"x", if_generation_match=0)
        check("create-if-absent rejected when present", False, "no error")
    except gexc.PreconditionFailed:
        check("create-if-absent rejected when present", True, "412")

    b2 = bucket.blob("counter")
    b2.upload_from_string(b"2", if_generation_match=gen1)
    gen2 = b2.generation
    check("CAS with current generation succeeds", gen2 != gen1, f"gen1={gen1} gen2={gen2}")

    try:
        bucket.blob("counter").upload_from_string(b"3", if_generation_match=gen1)
        check("CAS with stale generation rejected", False, "no error")
    except gexc.PreconditionFailed:
        check("CAS with stale generation rejected", True, "412")

    got = bucket.get_blob("counter")
    check("get_blob reports generation", got is not None and got.generation == gen2)
    data = bucket.blob("counter").download_as_bytes(if_generation_match=gen2)
    check("download content matches", data == b"2")

    try:
        bucket.blob("counter").download_as_bytes(if_generation_match=gen1)
        check("download with stale generation rejected", False)
    except gexc.PreconditionFailed:
        check("download with stale generation rejected", True, "412")

    listed = {b.name: b.generation for b in client.list_blobs(bucket_name)}
    check("list reports generation", listed.get("counter") == gen2, str(listed))

    try:
        bucket.blob("counter").delete(if_generation_match=gen1)
        check("delete with stale generation rejected", False)
    except gexc.PreconditionFailed:
        check("delete with stale generation rejected", True, "412")

    # compose
    for i in range(3):
        bucket.blob(f"part-{i}").upload_from_string(f"p{i};".encode())
    dest = bucket.blob("composed")
    dest.compose([bucket.blob(f"part-{i}") for i in range(3)])
    check("compose concatenates", bucket.blob("composed").download_as_bytes() == b"p0;p1;p2;")

    # prefix listing with delimiter
    bucket.blob("events/r1/a").upload_from_string(b"")
    bucket.blob("events/r2/a").upload_from_string(b"")
    it = client.list_blobs(bucket_name, prefix="events/", delimiter="/")
    list(it)
    check("delimiter listing returns prefixes", set(it.prefixes) == {"events/r1/", "events/r2/"}, str(it.prefixes))

    # lexicographic ordering of list
    names = [b.name for b in client.list_blobs(bucket_name)]
    check("list is lexicographically ordered", names == sorted(names))

    # start_offset support (used for paging after cursor)
    names = [b.name for b in client.list_blobs(bucket_name, start_offset="part-1")]
    check("list start_offset honoured", names and names[0] == "part-1", str(names))

    if bucket.get_blob("counter") is None:
        check("object survives rejected delete", False, "stale-generation delete removed it")
    else:
        bucket.blob("counter").delete(if_generation_match=gen2)
        check("delete with current generation succeeds", bucket.get_blob("counter") is None)

    check("concurrent CAS increments are atomic", *concurrent_cas(bucket_name))
    return failures


def _incr_worker(args: tuple[str, int]) -> int:
    bucket_name, n = args
    client = storage.Client(project="test", credentials=AnonymousCredentials())
    bucket = client.bucket(bucket_name)
    conflicts = 0
    for _ in range(n):
        while True:
            b = bucket.get_blob("race")
            value = int(b.download_as_bytes())
            try:
                bucket.blob("race").upload_from_string(
                    str(value + 1).encode(), if_generation_match=b.generation
                )
                break
            except gexc.PreconditionFailed:
                conflicts += 1
    return conflicts


def concurrent_cas(bucket_name: str) -> tuple[bool, str]:
    import multiprocessing

    client = storage.Client(project="test", credentials=AnonymousCredentials())
    client.bucket(bucket_name).blob("race").upload_from_string(b"0")
    procs, per = 6, 40
    with multiprocessing.get_context("spawn").Pool(procs) as pool:
        conflicts = sum(pool.map(_incr_worker, [(bucket_name, per)] * procs))
    final = int(client.bucket(bucket_name).blob("race").download_as_bytes())
    return final == procs * per, f"final={final} expected={procs * per} conflicts_retried={conflicts}"


if __name__ == "__main__":
    sys.exit(main())

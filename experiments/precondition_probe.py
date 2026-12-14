"""Probe the precondition semantics this backend relies on, on the emulator or on real GCS.

    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/precondition_probe.py
    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/precondition_probe.py

On the emulator it creates a throwaway bucket. On real GCS it works under a fresh key prefix in
the given bucket and deletes that prefix at the end.

Part 1 prints PASS or FAIL per check. Part 2 measures contention on one hot object:
PROCS spawned processes each compare-and-swap increment one counter object PER times. A 412
(lost the race) and a 429 (rate limited) are both retried after a backoff; the run reports the
final value, both counts, and the achieved successful writes per second. Part 3 is one process
overwriting one object back to back for HOT_SECONDS, to see the single-object write ceiling.
Exit code is the number of failed checks.
"""

from __future__ import annotations

import multiprocessing
import random
import sys
import time

from google.api_core import exceptions as gexc

from dagster_gcs_storage.testing import client, real_bucket, session_prefix, target_name

PROCS = 6
PER = 40
HOT_SECONDS = 20
failures = 0


def check(name: str, ok: bool, detail: str = "") -> None:
    global failures
    if not ok:
        failures += 1
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}", flush=True)


def outcome(fn) -> str:
    """Run fn; return 'ok' or the HTTP status it raised."""
    try:
        fn()
        return "ok"
    except gexc.GoogleAPICallError as e:
        return f"{e.code} {type(e).__name__}"


def main() -> int:
    c = client()
    if real_bucket():
        bucket_name, base = real_bucket(), session_prefix("probe") + "/"
    else:
        import uuid

        bucket_name, base = f"probe-{uuid.uuid4().hex[:8]}", ""
        c.create_bucket(bucket_name)
    bucket = c.bucket(bucket_name)
    print(f"target: {target_name()}", flush=True)
    k = lambda name: base + name  # noqa: E731

    try:
        part1(c, bucket, bucket_name, k)
        part2(bucket_name, k)
        part3(bucket, k)
    finally:
        if real_bucket():
            names = [b.name for b in c.list_blobs(bucket_name, prefix=base)]
            for n in names:
                bucket.blob(n).delete()
            print(f"cleanup: deleted {len(names)} objects under {base}")
    return failures


def part1(c, bucket, bucket_name, k) -> None:
    blob = bucket.blob(k("counter"))
    blob.upload_from_string(b"1", if_generation_match=0)
    gen1 = blob.generation
    check("create returns generation", isinstance(gen1, int) and gen1 > 0, f"gen={gen1}")

    r = outcome(lambda: bucket.blob(k("counter")).upload_from_string(b"x", if_generation_match=0))
    check("create-if-absent rejected when present", r.startswith("412"), r)

    b2 = bucket.blob(k("counter"))
    b2.upload_from_string(b"2", if_generation_match=gen1)
    gen2 = b2.generation
    check("CAS with current generation succeeds", gen2 != gen1, f"gen1={gen1} gen2={gen2}")

    r = outcome(lambda: bucket.blob(k("counter")).upload_from_string(b"3", if_generation_match=gen1))
    check("CAS with stale generation rejected", r.startswith("412"), r)

    got = bucket.get_blob(k("counter"))
    check("get_blob reports generation", got is not None and got.generation == gen2)
    plain = bucket.blob(k("counter"))
    data = plain.download_as_bytes()
    check(
        "plain download reports generation (no metadata GET)",
        data == b"2" and plain.generation == gen2,
        f"generation={plain.generation}",
    )
    data = bucket.blob(k("counter")).download_as_bytes(if_generation_match=gen2)
    check("download with current generation succeeds", data == b"2")

    r = outcome(lambda: bucket.blob(k("counter")).download_as_bytes(if_generation_match=gen1))
    check("download with stale generation rejected", r.startswith("412"), r)

    listed = {b.name: b.generation for b in c.list_blobs(bucket_name, prefix=k(""))}
    check("list reports generation", listed.get(k("counter")) == gen2)

    r = outcome(lambda: bucket.blob(k("counter")).delete(if_generation_match=gen1))
    check("delete with stale generation rejected", r.startswith("412"), r)
    check("object survives rejected delete", bucket.get_blob(k("counter")) is not None)

    r = outcome(lambda: bucket.blob(k("counter")).delete(if_generation_match=gen2))
    check(
        "delete with current generation succeeds",
        r == "ok" and bucket.get_blob(k("counter")) is None,
        r,
    )

    r = outcome(lambda: bucket.blob(k("absent")).delete())
    check("delete of an absent object is 404", r.startswith("404"), r)

    for i in range(3):
        bucket.blob(k(f"part-{i}")).upload_from_string(f"p{i};".encode())
    dest = bucket.blob(k("composed"))
    dest.compose([bucket.blob(k(f"part-{i}")) for i in range(3)])
    check("compose concatenates", bucket.blob(k("composed")).download_as_bytes() == b"p0;p1;p2;")

    bucket.blob(k("events/r1/a")).upload_from_string(b"")
    bucket.blob(k("events/r2/a")).upload_from_string(b"")
    it = c.list_blobs(bucket_name, prefix=k("events/"), delimiter="/")
    list(it)
    check(
        "delimiter listing returns prefixes",
        set(it.prefixes) == {k("events/r1/"), k("events/r2/")},
        str(sorted(it.prefixes)),
    )

    names = [b.name for b in c.list_blobs(bucket_name, prefix=k(""))]
    check("list is lexicographically ordered", names == sorted(names))

    names = [b.name for b in c.list_blobs(bucket_name, prefix=k(""), start_offset=k("part-1"))]
    check("list start_offset honoured", bool(names) and names[0] == k("part-1"), str(names[:1]))


def _incr_worker(args: tuple[str, str, int]) -> dict:
    bucket_name, key, n = args
    bucket = client().bucket(bucket_name)
    stats = {"ok": 0, "412": 0, "429": 0, "other": 0, "other_kinds": set(), "backoff_s": 0.0}
    for _ in range(n):
        attempt = 0
        while True:
            try:
                data = bucket.blob(key)
                value = int(data.download_as_bytes())
                bucket.blob(key).upload_from_string(
                    str(value + 1).encode(), if_generation_match=data.generation, retry=None
                )
                stats["ok"] += 1
                break
            except gexc.PreconditionFailed:
                stats["412"] += 1
            except gexc.TooManyRequests:
                stats["429"] += 1
            except gexc.GoogleAPICallError as e:
                stats["other"] += 1
                stats["other_kinds"].add(f"{e.code} {type(e).__name__}")
            pause = min(2.0, 0.01 * (2**attempt)) * random.random()
            stats["backoff_s"] += pause
            time.sleep(pause)
            attempt += 1
    return stats


def part2(bucket_name: str, k) -> None:
    key = k("race")
    client().bucket(bucket_name).blob(key).upload_from_string(b"0")
    t = time.perf_counter()
    with multiprocessing.get_context("spawn").Pool(PROCS) as pool:
        results = pool.map(_incr_worker, [(bucket_name, key, PER)] * PROCS)
    elapsed = time.perf_counter() - t
    final = int(client().bucket(bucket_name).blob(key).download_as_bytes())
    tot = {f: sum(r[f] for r in results) for f in ("ok", "412", "429", "other", "backoff_s")}
    kinds = set().union(*(r["other_kinds"] for r in results))
    check(
        f"{PROCS} processes x {PER} CAS increments end at {PROCS * PER}",
        final == PROCS * PER,
        f"final={final} 412_retried={tot['412']} 429_retried={tot['429']} "
        f"other={tot['other']} {sorted(kinds)}",
    )
    print(
        f"INFO  contention: {tot['ok']} writes in {elapsed:.1f} s = {tot['ok'] / elapsed:.2f} "
        f"successful writes/s on one object; {tot['412'] + tot['429'] + tot['other']} failed "
        f"attempts; summed backoff {tot['backoff_s']:.1f} s",
        flush=True,
    )


def part3(bucket, k) -> None:
    key = k("hot")
    ok = rl = other = 0
    first_429 = None
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < HOT_SECONDS:
        try:
            bucket.blob(key).upload_from_string(str(ok).encode(), retry=None)
            ok += 1
        except gexc.TooManyRequests:
            rl += 1
            if first_429 is None:
                first_429 = (ok, time.perf_counter() - t0)
            time.sleep(0.05)
        except gexc.GoogleAPICallError:
            other += 1
    elapsed = time.perf_counter() - t0
    head = (
        f"INFO  one process, back-to-back unconditional overwrites of one object for "
        f"{elapsed:.0f} s: {ok} ok ({ok / elapsed:.2f}/s), {rl} x 429, {other} other errors"
    )
    print(head + (f"; first 429 after {first_429[0]} writes / {first_429[1]:.1f} s" if first_429 else ""))


if __name__ == "__main__":
    sys.exit(main())

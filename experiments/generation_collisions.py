"""Can two segments get the same generation? (layout v2 storage ids assume they cannot)

    DAGSTER_GCS_TEST_BUCKET=<bucket> uv run python experiments/generation_collisions.py
    STORAGE_EMULATOR_HOST=http://127.0.0.1:4443 uv run python experiments/generation_collisions.py

Knobs (environment): PROCS writer processes (16), THREADS writer threads per process (4),
SEGMENTS segments per scenario (60000), SCENARIOS (same_run,different_runs), RECORDS (path:
write one JSON line per segment there).

Each writer thread creates segment objects exactly as ``GCSEventLogStorageV2._write_segment``
does (create-only upload of a one-line JSONL body with the ``dgs`` metadata, under
``events/YYYY/MM/DD/<run>/<writer>-<seq>.jsonl``), back to back, and records the object name,
generation, metageneration, size, its process and thread, and when the upload started and
returned. same_run: every writer writes into one run directory; different_runs: one run per
process. Nothing is deleted until both scenarios have been written and analysed.

Analysis, twice and independently: from the writers' own records and from a full listing of
the prefix afterwards (name, generation, metageneration, size as GCS reports them). Counted:
generations shared by two or more object names across the whole prefix, and within one run
directory (where they would give two events the same storage id). For every shared generation
the evidence is printed and the segments are read back through GCSEventLogStorageV2 to show
the storage ids they get.
"""

from __future__ import annotations

import datetime
import json
import multiprocessing as mp
import os
import threading
import time
import uuid
from collections import Counter, defaultdict

PROCS = int(os.environ.get("PROCS", "16"))
THREADS = int(os.environ.get("THREADS", "4"))
SEGMENTS = int(os.environ.get("SEGMENTS", "60000"))
SCENARIOS = os.environ.get("SCENARIOS", "same_run,different_runs").split(",")
RECORDS = os.environ.get("RECORDS")


def _bucket() -> str:
    from dagster_gcs_storage.testing import bucket_for

    return bucket_for("dagster-gcs-storage-bench")


def writer(args):
    """One process: THREADS threads, each writing ``n`` segments back to back."""
    from google.cloud import storage  # noqa: F401  (import before the clock starts)

    from dagster_gcs_storage import GCSBucketStore

    prefix, run_dir, n, start_at = args
    pid = os.getpid()
    out: list[dict] = []
    errors: list[str] = []
    lock = threading.Lock()
    date = datetime.datetime.now(datetime.UTC).strftime("%Y/%m/%d")
    body = (json.dumps({"msg": "x" * 200}) + "\n").encode()
    meta = {"dgs": json.dumps({"n": 1}, separators=(",", ":"))}

    def run(t: int) -> None:
        store = GCSBucketStore(_bucket(), prefix)  # one client per thread
        bucket = store._bucket
        writer_id = f"{pid}-{t}-{uuid.uuid4().hex[:8]}"
        mine = []
        while time.time() < start_at:
            time.sleep(0.001)
        for seq in range(n):
            key = f"events/{date}/{run_dir}/{writer_id}-{seq:08d}.jsonl"
            blob = bucket.blob(store._full(key))
            blob.metadata = meta
            t0 = time.time()
            try:
                blob.upload_from_string(body, content_type="application/octet-stream",
                                        if_generation_match=0, retry=None)
            except Exception as e:  # 429/503: not retried, counted (the name is not reused)
                errors.append(type(e).__name__)
                continue
            t1 = time.time()
            mine.append({"key": key, "gen": int(blob.generation), "metagen": int(blob.metageneration),
                         "size": int(blob.size), "pid": pid, "thread": t, "start": t0, "ret": t1})
        with lock:
            out.extend(mine)

    threads = [threading.Thread(target=run, args=(t,)) for t in range(THREADS)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    return out, errors


def shared(records: list[dict], scope) -> dict[tuple, list[dict]]:
    by: dict[tuple, list[dict]] = defaultdict(list)
    for r in records:
        by[(scope(r), r["gen"])].append(r)
    return {k: v for k, v in by.items() if len({r["key"] for r in v}) > 1}


def run_dir_of(r: dict) -> str:
    return r["key"].split("/")[-2]


def main() -> None:
    from dagster_gcs_storage import GCSBucketStore
    from dagster_gcs_storage.event_log_v2 import GCSEventLogStorageV2
    from dagster_gcs_storage.testing import delete_prefix, session_prefix, target_name

    bucket = _bucket()
    base = session_prefix("collide")
    print(f"target: {target_name()}  procs={PROCS} threads={THREADS} segments/scenario={SEGMENTS}"
          f"  prefix={base}", flush=True)
    per_proc = SEGMENTS // PROCS
    per_thread = per_proc // THREADS
    written: list[dict] = []
    analysed = False
    ctx = mp.get_context("spawn")
    try:
        with ctx.Pool(PROCS) as pool:
            for scenario in SCENARIOS:
                prefix = f"{base}/{scenario}"
                run0 = str(uuid.uuid4())
                jobs = [
                    (prefix, run0 if scenario == "same_run" else str(uuid.uuid4()),
                     per_thread, time.time() + 5.0)
                    for _ in range(PROCS)
                ]
                t = time.time()
                parts = pool.map(writer, jobs, chunksize=1)
                recs = [r for part, _ in parts for r in part]
                errs = Counter(e for _, es in parts for e in es)
                for r in recs:
                    r["scenario"] = scenario
                written.extend(recs)
                print(f"  {scenario}: {len(recs)} segments in {time.time() - t:.0f} s "
                      f"({len(recs) / (time.time() - t):.0f}/s), failed writes {dict(errs)}", flush=True)
        if RECORDS:
            with open(RECORDS, "w") as f:
                for r in written:
                    f.write(json.dumps(r) + "\n")

        # Independent view: list everything back.
        store = GCSBucketStore(bucket, base)
        listed = {}
        for b in store._client.list_blobs(store._bucket, prefix=store._full("")):
            listed[store._rel(b.name)] = (int(b.generation), int(b.metageneration), int(b.size))
        keys = {r["scenario"] + "/" + r["key"]: r for r in written}
        missing = [k for k in keys if k not in listed]
        mismatch = [k for k, r in keys.items() if k in listed and listed[k][0] != r["gen"]]
        print(f"written {len(written)}, distinct names {len(keys)}, listed {len(listed)}, "
              f"written but not listed {len(missing)}, generation differs from listing "
              f"{len(mismatch)}", flush=True)
        listed_gens = Counter(v[0] for v in listed.values())
        print(f"listing: {len(listed)} objects, {len(listed_gens)} distinct generations, "
              f"generations shared by 2+ names: {sum(1 for c in listed_gens.values() if c > 1)}")
        metagens = Counter(r["metagen"] for r in written)
        print(f"metagenerations: {dict(metagens)}")

        # Storage ids through the event log's own code (first and last id of each segment).
        ranges = {}
        for scenario in SCENARIOS:
            log = GCSEventLogStorageV2(GCSBucketStore(bucket, f"{base}/{scenario}"),
                                       flush_on_sigterm=False)
            for o in log._list_segments("events/"):
                ranges[f"{scenario}/{o.key}"] = log._seg_bounds(o)
        whole = shared(written, lambda r: "*")
        per_run = shared(written, lambda r: (r["scenario"], run_dir_of(r)))
        for name, groups in (("whole prefix", whole), ("within one run", per_run)):
            print(f"collisions, {name}: {len(groups)}")
        same_ids = sum(
            1 for g in per_run.values()
            if len({ranges[r["scenario"] + "/" + r["key"]] for r in g}) == 1
        )
        print(f"within-run collisions whose segments get identical storage ids: {same_ids}")
        for (_, gen), group in sorted(whole.items()):
            a, b = sorted(group, key=lambda r: r["start"])[:2]
            overlap = a["start"] < b["ret"] and b["start"] < a["ret"]
            print(json.dumps({"generation": gen, "segments": group, "writes_overlap": overlap,
                              "same_run": run_dir_of(a) == run_dir_of(b)}, indent=1))
            for r in group:  # the storage ids layout v2 gives the segment's events
                print(f"  {r['key']}: storage ids {ranges[r['scenario'] + '/' + r['key']]}")
        if not whole:
            spread = sorted(r["gen"] for r in written)
            gaps = [b - a for a, b in zip(spread, spread[1:])]
            print(f"gaps between consecutive generations: smallest {min(gaps)} us, "
                  f"under 10 us {sum(1 for g in gaps if g < 10)}, under 100 us "
                  f"{sum(1 for g in gaps if g < 100)}, under 1 ms {sum(1 for g in gaps if g < 1000)}"
                  f" (of {len(gaps)})")
        analysed = True
    finally:
        if analysed:
            t = time.time()
            n = delete_prefix(bucket, base)
            print(f"deleted {n} objects in {time.time() - t:.0f} s", flush=True)
        else:
            print(f"analysis did not finish: objects kept under {base}/ for inspection", flush=True)


if __name__ == "__main__":
    main()

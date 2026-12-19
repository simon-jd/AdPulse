"""Paired, cold-index replay of the complete disk-backed oracle. Run at the repo root."""

import argparse
import fcntl
import hashlib
import json
import math
import os
import platform
import resource
import signal
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from collections import Counter
from contextlib import closing, nullcontext
from pathlib import Path

from prepare_scaling_fixture import prepare
from scaling_worker import fingerprints

RECORDS = 200_000
MANIFEST = "83ce137954864d15df3a7259c681936821f17db31fa0db4213d602b9c4c8c698"


def worker(fixture, work, profile):
    from adpulse.archive import LocalObjects
    from adpulse.archive_index import ArchiveIndex
    from adpulse.disk import DiskWorkspace
    from adpulse.generator import generate, receipts
    from adpulse.oracle import calculate

    if Path(calculate.__code__.co_filename).resolve() != Path.cwd() / "adpulse/oracle.py":
        raise RuntimeError("incorrect source import")
    samples = Counter()

    def sample(signum, frame):
        # A mutually exclusive stack classification. Wall-clock samples in long
        # C calls can be delayed, so the stage stopwatch is authoritative.
        bucket = frame.f_code.co_name
        while frame:
            module = frame.f_globals.get("__name__", "")
            name = frame.f_code.co_name
            if (module == "adpulse.oracle" and name == "check") or module.startswith(
                ("jsonschema", "referencing", "jsonschema_rs")
            ):
                bucket = "schema validation"
                break
            if module == "adpulse.oracle" and name == "add":
                bucket = "aggregate"
                break
            if module == "adpulse.archive_index":
                bucket = "archive." + name
                break
            if module == "scaling_worker":
                bucket = "output hashing"
                break
            if module == "adpulse.oracle":
                bucket = "oracle." + name
            frame = frame.f_back
        samples[bucket] += 1

    objects = LocalObjects(fixture / "objects")
    warm = receipts(generate(users=512, seed=913, scenario="mixed")["transport"])
    with closing(DiskWorkspace(work / "warm.db")) as ws:
        fingerprints(calculate(warm, storage=ws))
    if profile:
        signal.signal(signal.SIGALRM, sample)
        signal.setitimer(signal.ITIMER_REAL, 0.002, 0.002)
    r0 = resource.getrusage(resource.RUSAGE_SELF)
    t0 = time.perf_counter()
    with closing(ArchiveIndex(work / "input.db")) as index:
        index.refresh(objects)
        cover = index.coverage()
        if cover["archived"] != RECORDS or not cover["archive_complete"]:
            raise AssertionError(cover)
        t1 = time.perf_counter()
        with closing(DiskWorkspace(work / "results.db")) as ws:
            result = calculate(index.packets(), release_id="fixed-fixture", storage=ws)
            t2 = time.perf_counter()
            proof = fingerprints(result)
            t3 = time.perf_counter()
    t4 = time.perf_counter()
    r = resource.getrusage(resource.RUSAGE_SELF)
    if profile:
        signal.setitimer(signal.ITIMER_REAL, 0)
    if proof["metadata"]["input_records"] != RECORDS:
        raise AssertionError(proof)
    # Reopen the databases after both connections have committed and closed.
    for db in ("input.db", "results.db"):
        with closing(sqlite3.connect(work / db)) as conn:
            if conn.execute("pragma quick_check").fetchone() != ("ok",):
                raise RuntimeError(db)
    scratch = sum((work / name).stat().st_size for name in ("input.db", "results.db"))
    print(
        json.dumps(
            dict(
                wall_s=t4 - t0,
                verify_s=t1 - t0,
                calculate_s=t2 - t1,
                output_s=t3 - t2,
                close_s=t4 - t3,
                user_s=r.ru_utime - r0.ru_utime,
                system_s=r.ru_stime - r0.ru_stime,
                peak_rss_bytes=r.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
                scratch_bytes=scratch,
                proof=proof,
                samples=samples,
            )
        )
    )


def summary(rows):
    times = sorted(r["wall_s"] for r in rows)
    return dict(
        seconds={str(q): times[math.ceil(q * len(times) / 100) - 1] for q in (50, 95, 99, 99.9)},
        median_s=statistics.median(times),
        sd_s=statistics.stdev(times) if len(times) > 1 else None,
        records_per_s=RECORDS * len(times) / sum(times),
        median_cpu_s=statistics.median(r["user_s"] + r["system_s"] for r in rows),
        median_rss=statistics.median(r["peak_rss_bytes"] for r in rows),
    )


def replay(args):
    fixture = args.fixture.resolve()
    if not fixture.exists():
        prepare(fixture, RECORDS)
    details = json.loads((fixture / "fixture.json").read_text())
    files = details["files"]
    encoded = json.dumps(files, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    if hashlib.sha256(encoded).hexdigest() != MANIFEST or any(
        hashlib.sha256((fixture / p).read_bytes()).hexdigest() != sha for p, sha in files.items()
    ):
        raise ValueError("expected the unmodified 200,000-record scaling fixture")
    report = dict(
        manifest=MANIFEST,
        python=sys.version,
        sqlite=sqlite3.sqlite_version,
        os=platform.platform(),
        revision=[],
        pairs=[],
        profiles=[],
    )
    if args.output.exists():
        raise FileExistsError(args.output)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    proof = None
    with tempfile.TemporaryDirectory() as tmp:
        roots = []
        for i, name in enumerate(args.revisions):
            sha = subprocess.check_output(
                ["git", "rev-parse", "--verify", name + "^{commit}"], text=True
            ).strip()
            report["revision"].append(sha)
            root = Path(tmp) / str(i)
            root.mkdir()
            source = subprocess.check_output(["git", "archive", sha, "adpulse", "contracts"])
            subprocess.run(["tar", "-xf", "-", "-C", str(root)], input=source, check=True)
            roots.append(root)
        for n in range(-1, args.pairs):
            for j in range(len(roots)) if n % 2 == 0 else reversed(range(len(roots))):
                src = roots[j]
                with (
                    tempfile.TemporaryDirectory(dir=tmp) as t,
                    open(args.lock, "a") if args.lock else nullcontext() as guard,
                ):
                    if guard is not None:
                        fcntl.flock(guard, fcntl.LOCK_EX)
                    cmd = [
                        sys.executable,
                        str(Path(__file__).resolve()),
                        "--fixture",
                        str(fixture),
                        "--worker",
                        t,
                        *(["--profile"] if n < 0 else []),
                    ]
                    run = json.loads(
                        subprocess.check_output(
                            cmd,
                            cwd=src,
                            text=True,
                            env=os.environ
                            | {"ADPULSE_ROOT": str(src), "PYTHONPATH": str(src), "PYTHONHASHSEED": "0"},
                        )
                    )
                proof = proof or run["proof"]
                if run.pop("proof") != proof:
                    raise AssertionError("output metadata, order or content diverged")
                report["outputs"] = proof
                report["profiles" if n < 0 else "pairs"].append(dict(arm=j, pair=n, **run))
                print(j, n, round(run["wall_s"], 3), run["samples"], flush=True)
                args.output.write_text(json.dumps(report, indent=2) + "\n")
    if args.pairs:
        report["summary"] = [
            summary([r for r in report["pairs"] if r["arm"] == i]) for i in range(len(roots))
        ]
        args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("revisions", nargs="*")
    p.add_argument("--fixture", type=Path, default=Path("artifacts/perf/fixture"))
    p.add_argument("--output", type=Path, default=Path("artifacts/perf/result.json"))
    p.add_argument("--worker", type=Path, help=argparse.SUPPRESS)
    p.add_argument("--profile", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--pairs", type=int, default=6)
    p.add_argument("--lock", type=Path)
    opts = p.parse_args()
    if opts.worker:
        worker(opts.fixture, opts.worker, opts.profile)
    elif len(opts.revisions) in (1, 2) and opts.pairs >= 0:
        replay(opts)
    else:
        p.error("pass the baseline and optionally the candidate commit")

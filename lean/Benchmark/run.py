#!/usr/bin/env python3
"""Repeat native benchmark binaries in shuffled order, retaining raw samples."""

import argparse
import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import statistics
import subprocess


# name, mode, records, record attributes, scopes, body bytes
WORKLOADS = [
    ("encode-minimal", "encode", 1, 0, 1, 0),
    ("encode-single", "encode", 1, 8, 1, 128),
    ("encode-32", "encode", 32, 8, 1, 128),
    ("encode-512", "encode", 512, 8, 1, 128),
    ("request-512", "request", 512, 8, 1, 128),
    ("wire-512", "wire", 512, 8, 1, 128),
    ("encode-wide", "encode", 512, 128, 1, 128),
    ("request-wide", "request", 512, 128, 1, 128),
    ("encode-scopes", "encode", 512, 8, 512, 128),
    ("request-scopes", "request", 512, 8, 512, 128),
    ("kernel-32", "kernel", 32, 8, 1, 128),
    ("kernel-512", "kernel", 512, 8, 1, 128),
    ("kernel-2048", "kernel", 2048, 8, 1, 128),
    ("saturated-drop", "drop", 1, 8, 1, 128),
    ("runtime-32", "runtime", 32, 8, 1, 128),
    ("runtime-512", "runtime", 512, 8, 1, 128),
    ("runtime-2048", "runtime", 2048, 8, 1, 128),
    ("runtime-encode-512", "runtime-encode", 512, 8, 1, 128),
]


def invoke(binary, workload, iterations, warmup):
    _, mode, count, width, scopes, body = workload
    result = subprocess.run(
        [str(binary), mode, str(count), str(width), str(scopes),
         str(iterations), str(warmup), str(body)],
        check=True, capture_output=True, text=True, timeout=120,
    )
    return json.loads(result.stdout)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", action="append", required=True,
                        metavar="LABEL=PATH")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--samples", type=int, default=7)
    parser.add_argument("--seconds", type=float, default=0.2,
                        help="target duration of the fastest variant/sample")
    parser.add_argument("--max-seconds", type=float, default=1.0,
                        help="cap calibrated duration of the slowest variant")
    parser.add_argument("--cpu", type=int,
                        help="pin child processes to this logical CPU (Linux)")
    parser.add_argument("--workload", action="append",
                        help="select workload names; default all")
    args = parser.parse_args()
    if args.samples < 3 or args.seconds <= 0 or args.max_seconds < args.seconds:
        parser.error("require at least 3 samples and 0 < seconds <= max-seconds")
    binaries = dict(item.split("=", 1) for item in args.binary)
    binaries = {label: Path(path).resolve() for label, path in binaries.items()}
    if args.cpu is not None:
        os.sched_setaffinity(0, {args.cpu})
    workloads = [w for w in WORKLOADS if not args.workload or w[0] in args.workload]
    if not workloads or (args.workload and set(args.workload) - {w[0] for w in workloads}):
        parser.error("unknown workload")
    results = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "platform": platform.platform(),
        "cpu_affinity": sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
        # Store portable identities, not machine-specific executable paths.
        "binaries": {label: {"sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
                     for label, path in binaries.items()},
        "samples": args.samples,
        "target_seconds": args.seconds,
        "max_seconds": args.max_seconds,
        "workloads": {},
    }
    rng = random.Random(0)
    for workload in workloads:
        name = workload[0]
        pilots = {label: invoke(path, workload, 1, 1)
                  for label, path in binaries.items()}
        if len({p["fingerprint"] for p in pilots.values()}) != 1:
            raise RuntimeError(f"{name}: wire fingerprints differ")
        # Same iteration/warmup count for every variant. Bound slow runs when
        # comparing an asymptotic improvement (e.g. O(n²) versus O(n) fills).
        fastest = min(p["elapsed_ns"] for p in pilots.values())
        slowest = max(p["elapsed_ns"] for p in pilots.values())
        iterations = max(1, min(math.ceil(args.seconds * 1e9 / fastest),
                                math.floor(args.max_seconds * 1e9 / slowest)))
        warmup = max(1, iterations // 10)
        labels = list(binaries)
        samples = {label: [] for label in labels}
        for _ in range(args.samples):
            rng.shuffle(labels)
            for label in labels:
                value = invoke(binaries[label], workload, iterations, warmup)
                if value["fingerprint"] != pilots[label]["fingerprint"]:
                    raise RuntimeError(f"{name}: unstable fingerprint")
                samples[label].append(value)
        if len({value["checksum"] for values in samples.values() for value in values}) != 1:
            raise RuntimeError(f"{name}: variant checksums differ")
        summary = {}
        for label, values in samples.items():
            timings = [value["elapsed_ns"] / iterations for value in values]
            q1, _, q3 = statistics.quantiles(timings, n=4, method="inclusive")
            median = statistics.median(timings)
            summary[label] = {
                "median_ns_per_op": median,
                "iqr_ns_per_op": [q1, q3],
                "records_per_second": workload[2] * 1e9 / median,
                "raw": values,
            }
        results["workloads"][name] = summary
        print(name + ": " + ", ".join(
            f"{label}={data['median_ns_per_op'] / 1000:.3f} us/op"
            for label, data in summary.items()), flush=True)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()

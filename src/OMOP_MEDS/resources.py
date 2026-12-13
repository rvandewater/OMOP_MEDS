"""How many worker processes fit in the job's CPUs and memory, shared by the post-check and `omop_codes_metadata`.

The CPUs and memory are the job's (SLURM's or LSF's variables, the cgroup's limits, CPU affinity), else the
machine's: `OMOP_MEDS.precheck.allocation`. Each user gives its own first estimate of a worker's memory and lowers
the number of workers once their measured peak memory (`peak_rss`) shows they need more.
"""

from __future__ import annotations

import sys
from collections.abc import Sequence
from pathlib import Path

try:
    import resource
except ImportError:  # Windows
    resource = None

#: The workers together may use this share of the job's memory: the rest is headroom for the parent (which holds
#: the merged counts), the page cache and Polars' spikes.
MEMORY_SHARE = 0.65
#: The post-check's estimate of a worker's memory before its first shard is measured: a process with Polars loaded
#: (about 110 MiB) and Polars' fixed costs, plus this many times the size of the largest shard file. Measured peak
#: RSS over a fresh process, on synthetic shards with the output's columns (0.25-8 M events, 3-140 MiB files, 1 and
#: 4 Polars threads): 0.1-0.7 GiB in all, 4-8 times the file size above the process at 50-140 MiB files (the
#: streaming engine keeps it low), more for small files whose fixed costs dominate. The estimate takes about twice
#: the measured peak.
WORKER_BASE_BYTES = 512 * 2**20
SHARD_MEMORY_FACTOR = 10


def worker_memory_estimate(shard_bytes: int) -> int:
    """The memory one worker is expected to need for a shard file of `shard_bytes` (see `SHARD_MEMORY_FACTOR`).

    Examples:
        >>> worker_memory_estimate(100 * 2**20) / 2**30
        1.4765625
    """
    return WORKER_BASE_BYTES + SHARD_MEMORY_FACTOR * shard_bytes


def plan_workers(
    cpus: int,
    memory_bytes: int,
    shard_bytes: Sequence[int],
    max_workers: int = 0,
    peak_bytes: int | None = None,
    parent_bytes: int = 0,
    per_worker_bytes: int | None = None,
) -> int:
    """How many shards to process at once: at most one per CPU and per shard, and as many as fit in the memory
    budget (`MEMORY_SHARE` of `memory_bytes`, less what the parent process holds, `parent_bytes`), each needing the
    peak RSS a worker has been measured at (`peak_bytes`), else `per_worker_bytes`, else the post-check's estimate
    for the largest shard (`worker_memory_estimate`). `max_workers` (0: none) caps it, e.g. at `--workers` or at the
    current count, so that a measured peak only lowers it. At least 1.

    Examples:
        >>> GiB = 2**30
        >>> plan_workers(8, 200 * GiB, [70 * 2**20] * 1298)  # CPU-bound
        8
        >>> plan_workers(8, 4 * GiB, [70 * 2**20] * 1298)  # memory-bound: 2.6 GiB budget, 1.2 GiB per worker
        2
        >>> plan_workers(8, 200 * GiB, [70 * 2**20] * 1298, max_workers=8, peak_bytes=40 * GiB)
        3
        >>> plan_workers(8, 200 * GiB, [70 * 2**20] * 3)  # no more workers than shards
        3
        >>> plan_workers(8, 200 * GiB, [70 * 2**20] * 1298, per_worker_bytes=20 * GiB)
        6
    """
    budget = int(MEMORY_SHARE * memory_bytes) - parent_bytes
    per_worker = (
        peak_bytes
        or per_worker_bytes
        or worker_memory_estimate(max(shard_bytes, default=0))
    )
    n = min(cpus, len(shard_bytes), budget // max(per_worker, 1))
    if max_workers:
        n = min(n, max_workers)
    return max(1, n)


def peak_rss() -> int:
    """This process's peak resident memory, in bytes (0 where unknown)."""
    if resource is None:
        return 0
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return (
        peak if sys.platform == "darwin" else peak * 1024
    )  # bytes on macOS, kilobytes on Linux


def current_rss() -> int:
    """This process's resident memory now (Linux), else its peak."""
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except OSError:
        pass
    return peak_rss()

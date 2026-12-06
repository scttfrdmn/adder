"""Cost estimation and display for adder.

The lines match ARCHITECTURE.md, "Cost Reporting Format", character for
character, and aji's internal/cost. They are written to stderr as plain text:
no markup, emoji codes, highlighting or wrapping.
"""

from __future__ import annotations

import sys

FARGATE_VCPU_PER_HOUR = 0.04048
FARGATE_GB_PER_HOUR = 0.004445


def estimate_cost_per_hour(cpu: int, memory_gb: int, workers: int) -> float:
    """Estimate cost per hour for a given worker configuration."""
    return workers * (cpu * FARGATE_VCPU_PER_HOUR + memory_gb * FARGATE_GB_PER_HOUR)


def estimate_cost(cpu: int, memory_gb: int, workers: int, hours: float) -> float:
    """Estimate total cost for a given duration."""
    return estimate_cost_per_hour(cpu, memory_gb, workers) * hours


def format_duration(seconds: float) -> str:
    """Format a duration as aji does: "15.3s", or "2m 4.5s" from a minute up."""
    if seconds < 60:
        return f"{seconds:.1f}s"
    minutes = int(seconds // 60)
    return f"{minutes}m {seconds - minutes * 60:.1f}s"


def _emit(line: str) -> None:
    print(line, file=sys.stderr, flush=True)


def print_start(workers: int) -> None:
    _emit(f"\U0001f680 Starting burst cluster with {workers} workers")


def print_cost_estimate(rate: float) -> None:
    _emit(f"\U0001f4b0 Estimated cost: ~${rate:.2f}/hour")


def print_processing(total: int, workers: int) -> None:
    _emit(f"\U0001f4ca Processing {total} items with {workers} workers")


def print_chunks(chunks: int, avg: int) -> None:
    _emit(f"\U0001f4e6 Created {chunks} chunks (avg {avg} items per chunk)")


def print_submitting() -> None:
    _emit("\U0001f680 Submitting tasks...")


def print_submitted(n: int) -> None:
    _emit(f"\u2713 Submitted {n} tasks")


def print_progress(done: int, total: int, elapsed: float) -> None:
    _emit(f"\u23f3 Progress: {done}/{total} tasks ({format_duration(elapsed)} elapsed)")


def print_completed(elapsed: float) -> None:
    """The completion line, after the blank line that ends the progress lines."""
    _emit("")
    _emit(f"\u2713 Completed in {format_duration(elapsed)}")


def print_actual_cost(cost: float) -> None:
    _emit(f"\U0001f4b0 Actual cost: ${cost:.2f}")


def print_quota_warning(req: int, req_vcpu: int, actual: int, actual_vcpu: int) -> None:
    _emit(
        f"\u26a0 Requested {req} workers ({req_vcpu} vCPUs) but quota allows "
        f"{actual} workers ({actual_vcpu} vCPUs)"
    )
    _emit(
        f"\u26a0 Using {actual} workers instead. Request quota increase: "
        "https://console.aws.amazon.com/servicequotas/"
    )


def print_warning(message: str) -> None:
    _emit(f"\u26a0 {message}")


def print_cost_alert(threshold: float) -> None:
    _emit(f"\u26a0 Estimated cost exceeds alert threshold of ${threshold:.2f}")

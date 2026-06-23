"""Alert rules evaluated after each micro-batch. Pure functions -> easy to test."""
from __future__ import annotations

from .config import Settings
from .validation import BatchResult


def evaluate(result: BatchResult, s: Settings) -> list[tuple[str, str]]:
    """Return a list of (severity, message) alerts triggered by this batch."""
    alerts: list[tuple[str, str]] = []
    if result.n_total == 0:
        return alerts

    fail_rate = result.n_failed / result.n_total
    if fail_rate >= s.alert_fail_rate:
        alerts.append(
            (
                "critical" if fail_rate >= 2 * s.alert_fail_rate else "warning",
                f"Fail rate {fail_rate:.0%} ≥ threshold {s.alert_fail_rate:.0%} "
                f"({result.n_failed}/{result.n_total} records)",
            )
        )

    # Any freshness breach is worth surfacing on its own.
    stale = sum(c for k, c in result.check_counts.items() if k.endswith("freshness_lag_s"))
    if stale:
        alerts.append(("warning", f"{stale} record(s) failed freshness check"))

    return alerts

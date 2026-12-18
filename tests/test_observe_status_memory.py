"""status.memory_mb: the peak is in the same unit (MB of 10^6 bytes) as the current RSS, so a
peak is never below the RSS it already passed (getrusage gives KiB on Linux, bytes on macOS)."""

import resource
import sys
from types import SimpleNamespace

from apab.observe import status


def _rusage(maxrss):
    return lambda who: SimpleNamespace(ru_maxrss=maxrss)


def test_peak_on_linux_is_kibibytes_converted_to_mb(monkeypatch):
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(resource, "getrusage", _rusage(1_000_000))  # KiB
    assert status.memory_mb()["peak_rss_mb"] == 1024.0


def test_peak_on_macos_is_bytes_converted_to_mb(monkeypatch):
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(resource, "getrusage", _rusage(1_024_000_000))  # bytes
    assert status.memory_mb()["peak_rss_mb"] == 1024.0


def test_peak_is_not_below_the_current_rss():
    mem = status.memory_mb()
    if mem["rss_mb"] is not None and mem["peak_rss_mb"] is not None:
        assert mem["peak_rss_mb"] >= mem["rss_mb"] - 1.0

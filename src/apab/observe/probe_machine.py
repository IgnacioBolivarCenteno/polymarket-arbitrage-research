"""Machine facts, open-file limit, exchange clock offset and thermal samples for the probe.

Everything here is best effort: a missing tool or file gives ``None`` and a note, never an
error, and nothing needs sudo.
"""

from __future__ import annotations

import contextlib
import email.utils
import glob
import importlib.metadata
import os
import platform
import re
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from typing import Any

CLOB_URL = "https://clob.polymarket.com"
PACKAGES = ("apab", "websockets", "httpx", "numpy", "scipy", "zstandard", "orjson")


def _run(cmd: Sequence[str], timeout: float = 5.0) -> str | None:
    try:
        r = subprocess.run(list(cmd), capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.SubprocessError):
        return None
    return r.stdout.strip() if r.returncode == 0 else None


def _int(v: str | None) -> int | None:
    try:
        return int(str(v).strip())
    except (TypeError, ValueError):
        return None


def raise_open_file_limit(targets: Sequence[int] = (1_048_576, 262_144, 65_536, 24_576, 10_240, 4_096)) -> dict:
    """Raise the soft RLIMIT_NOFILE as far as allowed (macOS refuses values above
    kern.maxfilesperproc even when the hard limit says unlimited, hence the descending tries)."""
    try:
        import resource
    except ImportError:
        return {"supported": False}
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    out: dict[str, Any] = {"before": soft, "hard": None if hard == resource.RLIM_INFINITY else hard}
    tries = [hard] + [t for t in targets if t < hard] if hard != resource.RLIM_INFINITY else list(targets)
    for t in tries:
        if t <= soft:
            break
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (t, hard))
            break
        except (ValueError, OSError):
            continue
    out["after"] = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
    return out


def _linux_cpu() -> dict[str, Any]:
    out: dict[str, Any] = {}
    with contextlib.suppress(OSError):
        with open("/proc/cpuinfo") as fh:
            text = fh.read()
        m = re.search(r"^model name\s*:\s*(.+)$", text, re.M)
        if m:
            out["model"] = m.group(1).strip()
        cores = set()
        phys = core = None
        for line in text.splitlines():
            if line.startswith("physical id"):
                phys = line.split(":")[1].strip()
            elif line.startswith("core id"):
                core = line.split(":")[1].strip()
            elif not line.strip():
                if core is not None:
                    cores.add((phys, core))
                phys = core = None
        if core is not None:
            cores.add((phys, core))
        if cores:
            out["physical_cores"] = len(cores)
    with contextlib.suppress(OSError, ValueError), open("/proc/meminfo") as fh:
        for line in fh:
            if line.startswith("MemTotal:"):
                out["memory_gb"] = round(int(line.split()[1]) * 1024 / 1e9, 1)
    with contextlib.suppress(AttributeError, OSError):
        out["usable_cpus"] = len(os.sched_getaffinity(0))
    return out


def _mac_cpu() -> dict[str, Any]:
    out: dict[str, Any] = {}

    def sysctl(name: str) -> str | None:
        return _run(["sysctl", "-n", name])

    out["model"] = sysctl("machdep.cpu.brand_string")
    out["physical_cores"] = _int(sysctl("hw.physicalcpu"))
    out["performance_cores"] = _int(sysctl("hw.perflevel0.physicalcpu"))
    out["efficiency_cores"] = _int(sysctl("hw.perflevel1.physicalcpu"))
    mem = _int(sysctl("hw.memsize"))
    if mem:
        out["memory_gb"] = round(mem / 1e9, 1)
    out["model_id"] = sysctl("hw.model")
    return {k: v for k, v in out.items() if v is not None}


def power_source() -> dict[str, Any]:
    """macOS: ``pmset -g batt`` (on battery?); Linux: /sys/class/power_supply."""
    if sys.platform == "darwin":
        text = _run(["pmset", "-g", "batt"])
        if text is None:
            return {"note": "pmset unavailable"}
        m = re.search(r"(\d+)%", text)
        return {"source": "battery" if "Battery Power" in text else ("ac" if "AC Power" in text else "unknown"),
                "on_battery": "Battery Power" in text, "charge_pct": int(m.group(1)) if m else None,
                "raw": text.splitlines()[0][:120] if text else ""}
    out: dict[str, Any] = {}
    for p in glob.glob("/sys/class/power_supply/*"):
        with contextlib.suppress(OSError):
            with open(os.path.join(p, "type")) as fh:
                kind = fh.read().strip()
            if kind == "Mains":
                with open(os.path.join(p, "online")) as fh:
                    out["on_battery"] = fh.read().strip() != "1"
                out["source"] = "battery" if out["on_battery"] else "ac"
    return out or {"source": "unknown (no power supply info: probably a desktop or a container)"}


def default_label(platform_name: str = sys.platform) -> str:
    """The machine's neutral name in probe results: ``mac`` or ``pc`` (never the host name, which
    often carries a person's name)."""
    return "mac" if platform_name == "darwin" else "pc"


def machine_facts(label: str | None = None) -> dict[str, Any]:
    cpu: dict[str, Any] = {"logical_cores": os.cpu_count()}
    if sys.platform == "darwin":
        cpu.update(_mac_cpu())
    elif sys.platform.startswith("linux"):
        cpu.update(_linux_cpu())
    if not cpu.get("model"):
        cpu["model"] = platform.processor() or platform.machine()
    memory = cpu.pop("memory_gb", None)
    versions = {}
    for pkg in PACKAGES:
        with contextlib.suppress(importlib.metadata.PackageNotFoundError):
            versions[pkg] = importlib.metadata.version(pkg)
    return {
        "label": label or default_label(),
        "platform": platform.platform(),
        "system": platform.system(),
        "machine": platform.machine(),
        "cpu": cpu,
        "memory_gb": memory,
        "python": sys.version.split()[0],
        "packages": versions,
        "power": power_source(),
        "container_hint": os.path.exists("/.dockerenv") or os.path.exists("/run/.containerenv"),
    }


# ------------------------------------------------------------------------------ clock offset


def offset_from_samples(samples: Sequence[tuple[float, float, int]]) -> dict[str, Any]:
    """Exchange-minus-local clock offset (ms) from ``(t_send_ms, t_recv_ms, server_s)`` samples
    whose server time has whole-second resolution (floored).

    Each sample bounds the offset: the server read its clock at some local time in
    [t_send, t_recv] and saw a value in [S, S+1 s), so offset is in (S - t_recv, S + 1000 -
    t_send). Intersecting the bounds of samples taken at different phases of the second narrows
    the estimate well below a second. If the bounds contradict each other (a jump, a bad
    sample), the minimum-round-trip sample's midpoint is used with a +-500 ms uncertainty."""
    good = [(a, b, s) for a, b, s in samples if b >= a]
    if not good:
        return {"offset_ms": None, "method": "no samples"}
    lo = max(s * 1000.0 - b for a, b, s in good)
    hi = min(s * 1000.0 + 1000.0 - a for a, b, s in good)
    rtt = min(b - a for a, b, _ in good)
    if lo <= hi:
        return {"offset_ms": round((lo + hi) / 2, 1), "uncertainty_ms": round((hi - lo) / 2, 1),
                "min_rtt_ms": round(rtt, 1), "samples": len(good), "method": "bounds intersection"}
    a, b, s = min(good, key=lambda x: x[1] - x[0])
    return {"offset_ms": round(s * 1000.0 + 500.0 - (a + b) / 2, 1), "uncertainty_ms": round(500 + rtt / 2, 1),
            "min_rtt_ms": round(rtt, 1), "samples": len(good), "method": "min round trip (bounds inconsistent)"}


def measure_offset(n: int = 24, spacing_s: float = 0.137, base_url: str = CLOB_URL,
                   wall_ms: Callable[[], float] = lambda: time.time() * 1000.0) -> dict[str, Any]:
    """Sample ``GET /time`` (whole unix seconds) and its HTTP ``Date`` header; see
    ``offset_from_samples``. Public read endpoint; returns a note instead of raising."""
    try:
        import httpx
    except ImportError:
        return {"offset_ms": None, "method": "httpx missing"}
    body: list[tuple[float, float, int]] = []
    header: list[tuple[float, float, int]] = []
    errors: list[str] = []
    try:
        with httpx.Client(timeout=5.0) as client:
            for _ in range(n):
                t0 = wall_ms()
                try:
                    r = client.get(f"{base_url}/time")
                except httpx.HTTPError as exc:
                    errors.append(str(exc)[:100])
                    time.sleep(spacing_s)
                    continue
                t1 = wall_ms()
                with contextlib.suppress(ValueError, TypeError):
                    v = int(float(r.text.strip()))
                    body.append((t0, t1, v // 1000 if v > 10**11 else v))
                date = r.headers.get("date")
                if date:
                    with contextlib.suppress(TypeError, ValueError):
                        header.append((t0, t1, int(email.utils.parsedate_to_datetime(date).timestamp())))
                time.sleep(spacing_s)
    except Exception as exc:  # proxy, TLS, DNS: the probe goes on without an offset
        errors.append(str(exc)[:100])
    out = offset_from_samples(body)
    out["date_header"] = offset_from_samples(header)
    if errors:
        out["errors"] = errors[:3]
    out["endpoint"] = f"{base_url}/time"
    return out


# ------------------------------------------------------------------------------ thermal


def parse_pmset_therm(text: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for m in re.finditer(r"([A-Za-z_]+)\s*=\s*(-?\d+)", text or ""):
        out[m.group(1)] = int(m.group(2))
    if "No thermal warning" in (text or ""):
        out.setdefault("thermal_warning", "none recorded")
    return out


def thermal_sample() -> dict[str, Any]:
    """macOS: ``pmset -g therm`` (CPU_Speed_Limit ...); Linux: mean/min CPU MHz and the hottest
    thermal zone, where readable."""
    if sys.platform == "darwin":
        text = _run(["pmset", "-g", "therm"])
        return parse_pmset_therm(text) if text is not None else {"note": "pmset unavailable"}
    out: dict[str, Any] = {}
    freqs = []
    for p in glob.glob("/sys/devices/system/cpu/cpu[0-9]*/cpufreq/scaling_cur_freq"):
        with contextlib.suppress(OSError, ValueError), open(p) as fh:
            freqs.append(int(fh.read().strip()) / 1000.0)
    if not freqs:
        with contextlib.suppress(OSError), open("/proc/cpuinfo") as fh:
            freqs = [float(x) for x in re.findall(r"^cpu MHz\s*:\s*([\d.]+)", fh.read(), re.M)]
    if freqs:
        out["cpu_mhz_mean"] = round(sum(freqs) / len(freqs))
        out["cpu_mhz_min"] = round(min(freqs))
    temps = []
    for p in glob.glob("/sys/class/thermal/thermal_zone*/temp"):
        with contextlib.suppress(OSError, ValueError), open(p) as fh:
            temps.append(int(fh.read().strip()) / 1000.0)
    if temps:
        out["temp_c_max"] = round(max(temps), 1)
    return out

"""The machine's state for the dashboard (docs/observe_dashboard.md, "The machine"): how busy the
computer the observer runs on is, sampled by the DASHBOARD process, never by the observer.

Standard library only. Every value is ``None`` when the platform cannot give it; nothing raises.
Totals only, by design: the sampler never reads, keeps or returns the name of a process, window,
network, host or user - it adds numbers up (CPU ticks, bytes of the network interfaces, free
memory) and keeps nothing else. Interface names are used only to leave out loopback and virtual
interfaces and are dropped at once.

Sources:
- CPU in use (all programs): Linux ``/proc/stat``; macOS the Mach ``host_statistics``
  (``HOST_CPU_LOAD_INFO``, through ctypes, no subprocess), falling back to the sum of
  ``ps -A -o %cpu=`` (numbers only). Load average: ``os.getloadavg``.
- Heat (macOS only): ``pmset -g therm`` (``CPU_Speed_Limit``; the thermal warning level), read at
  most every :data:`THERM_EVERY_S`, since it changes slowly.
- Memory: Linux ``/proc/meminfo`` (``MemAvailable``) and ``/proc/pressure/memory``; macOS
  ``sysctl kern.memorystatus_level kern.memorystatus_vm_pressure_level hw.memsize`` (the free
  percentage that ``memory_pressure`` prints, and the kernel's pressure level).
- Network: bytes in / out of the physical interfaces, Linux ``/proc/net/dev``, macOS
  ``netstat -ibn`` (the ``<Link#..>`` rows).
- Wi-Fi signal: Linux ``/proc/net/wireless`` (dBm); macOS None (no command gives it cheaply
  without also printing the network's name).
"""

from __future__ import annotations

import contextlib
import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

try:
    import resource
except ImportError:  # pragma: no cover - not on Windows (Windows only studies copies: no observer there)
    resource = None  # type: ignore[assignment]


THERM_EVERY_S = 60.0  # pmset -g therm at most this often (heat changes over minutes)
RUN_TIMEOUT_S = 3.0
MBIT = 1e6 / 8  # bytes per Mbit

# interfaces whose traffic is counted elsewhere too (tunnels, bridges, peer-to-peer links) or
# never leaves the machine: left out of the totals
SKIP_IFACE_PREFIXES = ("lo", "utun", "gif", "stf", "awdl", "llw", "anpi", "bridge", "ap", "ipsec", "docker", "veth",
                       "br-", "virbr", "tun", "tap", "wg", "vmnet", "cni", "flannel", "cali", "tailscale", "zt")

# macOS kern.memorystatus_vm_pressure_level: 1 normal, 2 warning, 4 critical -> 0 / 1 / 2
MAC_PRESSURE = {1: 0, 2: 1, 4: 2}
PRESSURE_WORDS = ("normal", "warning", "critical")
# Linux PSI (/proc/pressure/memory, share of the last 10 s some / all tasks waited for memory)
PSI_WARN_SOME = 10.0
PSI_CRITICAL_FULL = 10.0


def _f(text: str | None) -> float | None:
    try:
        return float(str(text).strip())
    except (TypeError, ValueError):
        return None


def run(cmd: Sequence[str], timeout: float = RUN_TIMEOUT_S) -> str | None:
    """A command's stdout; None when it is missing, fails or times out (never raises)."""
    exe = shutil.which(cmd[0]) or next((p for p in (f"/usr/sbin/{cmd[0]}", f"/usr/bin/{cmd[0]}", f"/sbin/{cmd[0]}")
                                        if os.path.exists(p)), None)
    if exe is None:
        return None
    try:
        r = subprocess.run([exe, *cmd[1:]], capture_output=True, text=True, timeout=timeout,
                           env={"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "LC_ALL": "C"})
    except (OSError, subprocess.SubprocessError, ValueError):
        return None
    return r.stdout if r.returncode == 0 else None


def _read(path: str) -> str | None:
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            return fh.read()
    except OSError:
        return None


def _counted_iface(name: str) -> bool:
    n = name.strip().rstrip("*").lower()
    return bool(n) and not n.startswith(SKIP_IFACE_PREFIXES)


# ------------------------------------------------------------------------------------- parsers


def parse_proc_stat(text: str | None) -> tuple[float, float] | None:
    """(busy ticks, total ticks) of the ``cpu`` line of /proc/stat (idle and iowait are not busy)."""
    for line in (text or "").splitlines():
        parts = line.split()
        if parts and parts[0] == "cpu":
            vals = [v for v in (_f(x) for x in parts[1:]) if v is not None]
            if len(vals) < 4:
                return None
            total = sum(vals[:8])  # guest time is already inside user / nice
            idle = vals[3] + (vals[4] if len(vals) > 4 else 0.0)
            return total - idle, total
    return None


def parse_ps_cpu(text: str | None) -> float | None:
    """The sum of a ``ps -A -o %cpu=`` column, in cores (100 % = one core)."""
    vals = [v for v in (_f(x.replace(",", ".")) for x in (text or "").split()) if v is not None]
    return sum(vals) / 100.0 if vals else None


def parse_meminfo(text: str | None) -> dict[str, float | None]:
    """``free_gb`` (MemAvailable) and ``total_gb`` from /proc/meminfo."""
    kb: dict[str, float] = {}
    for line in (text or "").splitlines():
        m = re.match(r"(\w+):\s+(\d+)", line)
        if m:
            kb[m.group(1)] = float(m.group(2))
    avail = kb.get("MemAvailable")
    if avail is None and "MemFree" in kb:
        avail = kb["MemFree"] + kb.get("Buffers", 0.0) + kb.get("Cached", 0.0)
    return {"free_gb": None if avail is None else avail * 1024 / 1e9,
            "total_gb": kb["MemTotal"] * 1024 / 1e9 if "MemTotal" in kb else None}


def parse_psi(text: str | None) -> int | None:
    """Pressure 0 / 1 / 2 (normal / warning / critical) from /proc/pressure/memory."""
    some = full = None
    for line in (text or "").splitlines():
        m = re.match(r"(some|full)\s.*?avg10=([\d.]+)", line)
        if m:
            if m.group(1) == "some":
                some = float(m.group(2))
            else:
                full = float(m.group(2))
    if some is None and full is None:
        return None
    if full is not None and full >= PSI_CRITICAL_FULL:
        return 2
    return 1 if some is not None and some >= PSI_WARN_SOME else 0


def parse_mac_sysctl(text: str | None) -> dict[str, float | int | None]:
    """``free_gb``, ``total_gb``, ``pressure`` (0 / 1 / 2) from
    ``sysctl kern.memorystatus_level kern.memorystatus_vm_pressure_level hw.memsize``
    (``name: value`` lines; ``kern.memorystatus_level`` is the free percentage that
    ``memory_pressure`` prints as "System-wide memory free percentage")."""
    vals: dict[str, float] = {}
    for line in (text or "").splitlines():
        m = re.match(r"\s*([\w.]+)\s*[:=]\s*(-?[\d.]+)\s*$", line)
        if m:
            vals[m.group(1)] = float(m.group(2))
    total = vals.get("hw.memsize")
    level = vals.get("kern.memorystatus_level")
    free = total * level / 100 / 1e9 if total and level is not None and 0 <= level <= 100 else None
    raw = vals.get("kern.memorystatus_vm_pressure_level")
    return {"free_gb": free, "total_gb": total / 1e9 if total else None,
            "pressure": MAC_PRESSURE.get(int(raw)) if raw is not None else None}


def parse_memory_pressure(text: str | None) -> float | None:
    """The free percentage from ``memory_pressure``'s output (kept for an external sampler)."""
    m = re.search(r"free percentage:\s*([\d.]+)\s*%", text or "")
    return float(m.group(1)) if m else None


def parse_pmset_therm(text: str | None) -> dict[str, int | None]:
    """``speed_limit`` (``CPU_Speed_Limit``, %; None when pmset reports none: Apple silicon prints
    only notes while no limit is recorded) and ``warning`` (the thermal warning level: 0 when
    "No thermal warning level has been recorded", the number when one is, None when unknown)."""
    t = text or ""
    speed = None
    m = re.search(r"CPU_Speed_Limit\s*=\s*(\d+)", t)
    if m:
        speed = int(m.group(1))
    warning: int | None = None
    if re.search(r"no thermal warning level", t, re.I):
        warning = 0
    m = re.search(r"thermal warning level[^\d\n]*?(\d+)", t, re.I)
    if m and not re.search(r"no thermal warning level", m.group(0), re.I):
        warning = int(m.group(1))
    elif warning is None and re.search(r"thermal warning level", t, re.I):
        warning = 1  # a level is recorded but not as a number: some warning
    if warning is None and speed is not None:
        warning = 0
    return {"speed_limit": speed, "warning": warning}


def parse_proc_net_dev(text: str | None) -> tuple[int, int] | None:
    """(bytes in, bytes out) over the counted interfaces of /proc/net/dev."""
    rx = tx = 0
    seen = False
    for line in (text or "").splitlines():
        if ":" not in line:
            continue
        name, _, rest = line.partition(":")
        cols = rest.split()
        if len(cols) < 9 or not _counted_iface(name):
            continue
        try:
            rx += int(cols[0])
            tx += int(cols[8])
            seen = True
        except ValueError:
            continue
    return (rx, tx) if seen else None


def parse_netstat_ib(text: str | None) -> tuple[int, int] | None:
    """(bytes in, bytes out) over the counted interfaces of ``netstat -ibn``: one ``<Link#n>`` row
    per interface (the address rows repeat the same counters). Columns are found by the header
    (``Ibytes`` / ``Obytes``), counted from the right, since an empty ``Address`` shifts the left."""
    lines = (text or "").splitlines()
    if not lines:
        return None
    head = lines[0].split()
    if "Ibytes" not in head or "Obytes" not in head:
        return None
    i_from_right = len(head) - head.index("Ibytes")
    o_from_right = len(head) - head.index("Obytes")
    rx = tx = 0
    seen = False
    counted: set[str] = set()
    for line in lines[1:]:
        cols = line.split()
        if len(cols) < max(i_from_right, o_from_right) + 1 or "<Link#" not in line:
            continue
        name = cols[0]
        if name in counted or not _counted_iface(name):
            continue
        try:
            rx += int(cols[len(cols) - i_from_right])
            tx += int(cols[len(cols) - o_from_right])
        except ValueError:
            continue
        counted.add(name)
        seen = True
    return (rx, tx) if seen else None


def parse_proc_wireless(text: str | None) -> float | None:
    """The strongest signal level (dBm) of /proc/net/wireless, None without a wireless interface."""
    best = None
    for line in (text or "").splitlines()[2:]:
        cols = line.replace(".", " ").split()
        if len(cols) >= 4:
            v = _f(cols[3])
            if v is not None and v < 0 and (best is None or v > best):
                best = v
    return best


# ------------------------------------------------------------------------------------- macOS CPU


class _MachTicks:
    """CPU ticks of the whole machine (user, system, idle, nice) from the Mach host statistics."""

    HOST_CPU_LOAD_INFO = 3
    COUNT = 4

    def __init__(self) -> None:
        import ctypes  # noqa: PLC0415 - only on macOS

        self.ctypes = ctypes
        self.lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
        self.lib.mach_host_self.restype = ctypes.c_uint
        self.host = self.lib.mach_host_self()  # once: each call adds a port reference

    def read(self) -> tuple[float, float] | None:
        c = self.ctypes
        info = (c.c_uint * self.COUNT)()
        count = c.c_uint(self.COUNT)
        if self.lib.host_statistics(self.host, self.HOST_CPU_LOAD_INFO, c.byref(info), c.byref(count)) != 0:
            return None
        user, system, idle, nice = (float(x) for x in info)
        return user + system + nice, user + system + idle + nice


# ------------------------------------------------------------------------------------- sampler


@dataclass
class MachineSampler:
    """One :meth:`sample` per dashboard tick. Rates (CPU, network) are differences against the
    previous sample, so the first sample has them None. ``platform`` and the readers are
    injectable for tests (canned outputs)."""

    platform: str = sys.platform
    read_file: Callable[[str], str | None] = _read
    run_cmd: Callable[[Sequence[str]], str | None] = run
    mono: Callable[[], float] = time.monotonic
    therm_every_s: float = THERM_EVERY_S
    _prev_cpu: tuple[float, float] | None = None
    _prev_net: tuple[int, int, float] | None = None
    _therm: dict[str, int | None] | None = None
    _therm_at: float | None = None
    _mach: Any = None
    _mach_failed: bool = False
    cost: dict[str, float | None] = field(default_factory=lambda: {"cpu_s": 0.0, "samples": 0})

    @property
    def mac(self) -> bool:
        return self.platform == "darwin"

    def _cpu_ticks(self) -> tuple[float, float] | None:
        if not self.mac:
            return parse_proc_stat(self.read_file("/proc/stat"))
        if self._mach is None and not self._mach_failed:
            try:
                self._mach = _MachTicks()
            except Exception:  # no libSystem / ctypes: the ps fallback
                self._mach_failed = True
        if self._mach is not None:
            with contextlib.suppress(Exception):
                return self._mach.read()
        return None

    def _cpu(self, cores: int | None) -> float | None:
        """Cores busy on the whole machine since the previous sample."""
        ticks = self._cpu_ticks()
        if ticks is None:
            if self.mac:  # fallback: the processes' own (decayed) %cpu, numbers only
                return parse_ps_cpu(self.run_cmd(["ps", "-A", "-o", "%cpu="]))
            return None
        prev, self._prev_cpu = self._prev_cpu, ticks
        if prev is None or cores is None:
            return None
        busy, total = ticks[0] - prev[0], ticks[1] - prev[1]
        if total <= 0 or busy < 0:
            return None
        return min(float(cores), busy / total * cores)

    def _memory(self) -> dict[str, Any]:
        if self.mac:
            return parse_mac_sysctl(self.run_cmd(
                ["sysctl", "kern.memorystatus_level", "kern.memorystatus_vm_pressure_level", "hw.memsize"]))
        mem = parse_meminfo(self.read_file("/proc/meminfo"))
        pressure = parse_psi(self.read_file("/proc/pressure/memory"))
        if pressure is None and mem["free_gb"] is not None and mem["total_gb"]:
            share = mem["free_gb"] / mem["total_gb"]
            pressure = 2 if share < 0.05 else 1 if share < 0.10 else 0
        return {**mem, "pressure": pressure}

    def _heat(self) -> dict[str, int | None]:
        if not self.mac:
            return {"speed_limit": None, "warning": None}
        now = self.mono()
        if self._therm is None or self._therm_at is None or now - self._therm_at >= self.therm_every_s:
            text = self.run_cmd(["pmset", "-g", "therm"])
            self._therm = parse_pmset_therm(text) if text is not None else {"speed_limit": None, "warning": None}
            self._therm_at = now
        return dict(self._therm)

    def _net(self) -> tuple[float | None, float | None]:
        counters = (parse_netstat_ib(self.run_cmd(["netstat", "-ibn"])) if self.mac
                    else parse_proc_net_dev(self.read_file("/proc/net/dev")))
        if counters is None:
            return None, None
        now = self.mono()
        prev, self._prev_net = self._prev_net, (counters[0], counters[1], now)
        if prev is None or now <= prev[2]:
            return None, None
        dt = now - prev[2]
        din, dout = counters[0] - prev[0], counters[1] - prev[1]
        if din < 0 or dout < 0:  # a counter reset (interface came back)
            return None, None
        return din / dt / MBIT, dout / dt / MBIT

    def sample(self) -> dict[str, Any]:
        """``cores``, ``load1``, ``cpu`` (cores busy, all programs), ``speed_limit``, ``therm``,
        ``mem_free_gb``, ``mem_total_gb``, ``mem_pressure`` (0 normal / 1 warning / 2 critical),
        ``net_in`` / ``net_out`` (Mbit/s, all programs), ``wifi_dbm``. Totals only."""
        t_cpu = time.process_time()
        t_child = _children_cpu()
        out: dict[str, Any] = {"cores": None, "load1": None, "cpu": None, "speed_limit": None, "therm": None,
                               "mem_free_gb": None, "mem_total_gb": None, "mem_pressure": None,
                               "net_in": None, "net_out": None, "wifi_dbm": None}
        with contextlib.suppress(Exception):
            out["cores"] = os.cpu_count()
        with contextlib.suppress(OSError, AttributeError):
            out["load1"] = os.getloadavg()[0]
        def heat() -> dict[str, Any]:
            h = self._heat()
            return {"speed_limit": h["speed_limit"], "therm": h["warning"]}

        def memory() -> dict[str, Any]:
            m = self._memory()
            return {"mem_free_gb": m.get("free_gb"), "mem_total_gb": m.get("total_gb"), "mem_pressure": m.get("pressure")}

        def net() -> dict[str, Any]:
            net_in, net_out = self._net()
            return {"net_in": net_in, "net_out": net_out}

        def wifi() -> dict[str, Any]:
            return {"wifi_dbm": None if self.mac else parse_proc_wireless(self.read_file("/proc/net/wireless"))}

        for part in (lambda: {"cpu": self._cpu(out["cores"])}, heat, memory, net, wifi):
            try:
                out.update(part())
            except Exception:  # one reader failing leaves its values None
                continue
        spent = (time.process_time() - t_cpu) + max(0.0, _children_cpu() - t_child)
        self.cost["cpu_s"] = (self.cost["cpu_s"] or 0.0) + spent
        self.cost["samples"] = (self.cost["samples"] or 0) + 1
        self.cost["last_cpu_ms"] = spent * 1000
        return out


def _children_cpu() -> float:
    """CPU seconds of this process's finished children (the sampler's subprocesses)."""
    if resource is None:
        return 0.0
    try:
        r = resource.getrusage(resource.RUSAGE_CHILDREN)
    except (OSError, ValueError):
        return 0.0
    return r.ru_utime + r.ru_stime


def other_cpu(machine_cpu: float | None, observer_cpu: float | None) -> float | None:
    """CPU (cores) of everything but the observer; never below 0 (the two are measured over
    slightly different intervals)."""
    if machine_cpu is None:
        return None
    return max(0.0, machine_cpu - (observer_cpu or 0.0))


# The observer counts its market data as payload; on the wire the same data is more (TCP / TLS /
# WebSocket framing) and every frame is acknowledged upstream. Measured on the observation machine (4 workers,
# 65.4 Mbit/s of payload, nothing else heavy): 72.2 Mbit/s in and 7.05 out, i.e. about 1.10 x in and
# 0.11 x out. Without these the observer's own overhead reads as 14 Mbit/s of "other traffic".
OBSERVER_WIRE_IN = 1.10
OBSERVER_WIRE_OUT = 0.11


def other_traffic(net_in: float | None, net_out: float | None, observer_mbit: float | None) -> float | None:
    """Mbit/s in and out of everything but the observer's market feed, whose share on the wire
    is estimated from its payload (OBSERVER_WIRE_IN / _OUT: approximate); never below 0."""
    if net_in is None and net_out is None:
        return None
    obs = observer_mbit or 0.0
    return max(0.0, (net_in or 0.0) - obs * OBSERVER_WIRE_IN) + max(0.0, (net_out or 0.0) - obs * OBSERVER_WIRE_OUT)


def pressure_word(level: Any) -> str | None:
    return PRESSURE_WORDS[int(level)] if isinstance(level, int | float) and 0 <= level <= 2 else None

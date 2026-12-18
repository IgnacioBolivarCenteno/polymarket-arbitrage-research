"""Memory by structure in a running observer process (``observe.debug_memory_every_s``, M1).

Every ``every_s`` seconds (0 = off, the default) the process logs one ``memory_structures``
event: its resident memory, what the allocators hold (glibc ``mallinfo2`` on Linux; CPython's
small-object allocator: arenas, bytes in live blocks, bytes free in its pools), and the sizes of
its structures. Structures are found by walking, from the process's root object (the runtime or
the coordinator), every attribute that holds an ``apab`` object (the store, the observer, the
feed, the controller, the verification and truth state, ...) and every ``apab`` module's globals
(the WarmLP float cache, the shared world tables, ``functools`` caches). For each container met
(dict, list, set, deque, numpy array, ...) it reports its length and an ESTIMATE of its deep size:
the mean deep size of up to :data:`SAMPLE` evenly spaced items times the length. Objects shared by
two structures are counted in both; objects that are themselves walked (the store held by the
observer) are not counted inside another one; objects the items of one container share (a feed
connection held by each of its tokens) are counted once in it. The structures overlap, so there is
no total: the sizes that add up are ``rss_mb`` and the allocators' (``alloc``). The walk is cheap enough to run on the event loop
every few minutes (tens of milliseconds on a worker); ``tracemalloc`` is not used (too slow).

Read the series with ``grep memory_structures observe-*.jsonl``: a structure whose ``n`` and
``mb`` level off has a bound; one that grows with every reload, hour, window or reconnect has not.
``rss_mb`` minus ``alloc.live_mb`` is what the allocators hold beyond the live objects
(fragmentation, the high water of a reload).
"""

from __future__ import annotations

import array
import asyncio
import collections
import ctypes
import functools
import gc
import logging
import os
import re
import sqlite3
import sys
import tempfile
import threading
import time
import types
from collections.abc import Callable, Iterable, Mapping
from typing import Any

log = logging.getLogger("apab.observe.memlog")

SAMPLE = 48  # items of a container whose deep size is measured
ITEM_OBJECTS_MAX = 4000  # objects visited at most for one item's deep size (then the item counts as that)
WALK_DEPTH = 5  # attribute hops from the root
MIN_REPORT_BYTES = 256_000  # containers below this (estimated) and below MIN_REPORT_N items are not listed
MIN_REPORT_N = 2000
TOP = 60  # at most this many structures per event
SMALL_HUB = 64  # a dict or list of at most this many apab objects: each is walked as a node

_LEAVES = (str, bytes, int, float, complex, bool, type(None), range, slice)
_STOP = (types.ModuleType, type, types.FunctionType, types.BuiltinFunctionType, types.MethodType,
         types.CodeType, types.FrameType, types.CoroutineType, types.GeneratorType, functools.partial,
         logging.Logger, logging.Handler, asyncio.AbstractEventLoop, asyncio.Future, threading.Thread,
         sqlite3.Connection)


def _is_apab(obj: Any) -> bool:
    mod = getattr(type(obj), "__module__", "") or ""
    return mod == "apab" or mod.startswith("apab.")


def _attrs(obj: Any) -> Iterable[tuple[str, Any]]:
    d = getattr(obj, "__dict__", None)
    if isinstance(d, dict):
        yield from list(d.items())
    for cls in type(obj).__mro__:
        for name in getattr(cls, "__slots__", ()) or ():
            if name in ("__dict__", "__weakref__"):
                continue
            try:
                yield name, getattr(obj, name)
            except AttributeError:
                continue


def _container_len(obj: Any) -> int | None:
    if isinstance(obj, dict | list | tuple | set | frozenset | collections.deque | bytearray | array.array):
        return len(obj)
    if _is_ndarray(obj):
        return int(obj.size)
    return None


def _is_ndarray(obj: Any) -> bool:
    return type(obj).__name__ == "ndarray" and hasattr(obj, "nbytes")


def reach(obj: Any, skip: set[int], limit: int = ITEM_OBJECTS_MAX) -> dict[int, int]:
    """The objects ``obj`` reaches (containers, instance attributes) with their own sizes, not
    entering the objects in ``skip`` (walked separately), modules, classes, functions, event
    loops, threads, connections; at most ``limit`` objects (a lower bound then)."""
    seen: dict[int, int] = {}
    stack = [obj]
    while stack and len(seen) < limit:
        o = stack.pop()
        i = id(o)
        if i in seen or i in skip or isinstance(o, _STOP):
            continue
        try:
            size = sys.getsizeof(o)
        except TypeError:
            continue
        if _is_ndarray(o):
            seen[i] = size + (int(o.nbytes) if o.base is None else 0)  # a view's data belongs to its base
            continue
        seen[i] = size
        if isinstance(o, _LEAVES):
            continue
        if isinstance(o, dict):
            stack.extend(o.keys())
            stack.extend(o.values())
        elif isinstance(o, list | tuple | set | frozenset | collections.deque):
            stack.extend(o)
        else:
            for _name, v in _attrs(o):
                stack.append(v)
    return seen


def deep_size(obj: Any, skip: set[int], limit: int = ITEM_OBJECTS_MAX) -> int:
    """Bytes of ``obj`` and of what it reaches (:func:`reach`)."""
    return sum(reach(obj, skip, limit).values())


def _sample(obj: Any, k: int) -> list[Any]:
    n = len(obj)
    if n == 0:
        return []
    step = max(1, n // k)
    if isinstance(obj, dict):
        items = list(obj.items()) if n <= k else [kv for j, kv in enumerate(obj.items()) if j % step == 0][:k]
        return items
    seq = list(obj) if not isinstance(obj, list | tuple) else obj
    return [seq[j] for j in range(0, n, step)][:k]


def _shared(obj: Any) -> dict[int, Any]:
    """The objects that two or more items of the container ARE or hold directly in a tuple, over
    EVERY item (not a sample): the feed connection held by each of its 200 tokens'
    ``(connection, seq)``, a market held by both its tokens. A sample of 48 items meets few of
    them twice, so without this each counted as the item's own and the mean was multiplied by the
    length (the 10.5-11.3 GB "structures" of a 0.7 GB worker in a trial)."""
    values = obj.values() if isinstance(obj, dict) else obj
    first: set[int] = set()
    shared: dict[int, Any] = {}
    for v in list(values):
        for x in (v, *v) if isinstance(v, tuple) else (v,):
            if isinstance(x, _LEAVES):
                continue
            i = id(x)
            if i in first:
                shared[i] = x
            else:
                first.add(i)
    return shared


def estimate(obj: Any, skip: set[int]) -> int:
    """Estimated deep size of a container: what each sampled item reaches alone, mean times the
    length, plus once what two or more sampled items reach (a feed group, a market held by several
    relationships). What the items share over the whole container (:func:`_shared`) is held, not
    owned: its own size counts once, what it holds belongs to the structure that owns it."""
    if _is_ndarray(obj):
        return int(obj.nbytes) if obj.base is None else 0
    if isinstance(obj, bytearray | array.array):
        return sys.getsizeof(obj)
    n = len(obj)
    own = sys.getsizeof(obj)
    items = _sample(obj, SAMPLE)
    if not items:
        return own
    values = [kv[1] for kv in items] if isinstance(obj, dict) else items
    # (only a container whose items hold objects: a set of token ids or a map to numbers shares nothing)
    common = _shared(obj) if n > len(items) and not all(isinstance(v, _LEAVES) for v in values) else {}
    skip2 = skip | {id(obj)} | set(common)
    reached = [reach(it, skip2) for it in items]
    if isinstance(obj, dict):  # (key, value) pairs: the pair tuple is not stored
        for it, r in zip(items, reached, strict=True):
            r.pop(id(it), None)
    count: dict[int, int] = {}
    for r in reached:
        for i in r:
            count[i] = count.get(i, 0) + 1
    shared: dict[int, int] = {}
    alone = 0
    for r in reached:
        for i, size in r.items():
            if count[i] > 1:
                shared[i] = size
            else:
                alone += size
    for i, x in common.items():  # held, not owned: its own size once (what it holds is its owner's structure)
        if i not in shared:
            try:
                shared[i] = sys.getsizeof(x)
            except TypeError:
                continue
    return own + int(alone / len(items) * n) + sum(shared.values())


def structures(roots: Mapping[str, Any], *, depth: int = WALK_DEPTH) -> list[dict[str, Any]]:
    """The containers reachable from ``roots`` through attributes of ``apab`` objects (and the
    ``apab`` modules' globals), each ``{"path", "n", "mb"}`` (``mb`` estimated), largest first."""
    nodes: dict[int, str] = {}
    containers: list[tuple[str, Any]] = []
    frontier = collections.deque((name, obj, 0) for name, obj in roots.items())  # breadth first: shortest paths
    seen_cont: set[int] = set()
    while frontier:
        path, obj, d = frontier.popleft()
        if id(obj) in nodes:
            continue
        nodes[id(obj)] = path
        for name, v in _attrs(obj):
            p = f"{path}.{name}"
            if _container_len(v) is not None:
                if id(v) not in seen_cont:
                    seen_cont.add(id(v))
                    containers.append((p, v))
                    if d < depth and isinstance(v, dict | list) and 0 < len(v) <= SMALL_HUB:
                        # a few apab objects (the feed's connections): walked themselves, so
                        # the structures that point at them do not each count them
                        pairs = v.items() if isinstance(v, dict) else enumerate(v)
                        frontier.extend((f"{p}[{k!s:.24}]", x, d + 1) for k, x in list(pairs)
                                        if _is_apab(x) and not isinstance(x, _STOP))
            elif d < depth and _is_apab(v) and not isinstance(v, _STOP):
                frontier.append((p, v, d + 1))
    for mname, mod in sorted(sys.modules.items()):
        if not (mname == "apab" or mname.startswith("apab.")) or mod is None:
            continue
        for name, v in list(vars(mod).items()):
            if name.startswith("__"):
                continue
            if _container_len(v) is not None and id(v) not in seen_cont:
                seen_cont.add(id(v))
                containers.append((f"{mname}.{name}", v))
            info = getattr(v, "cache_info", None)
            if callable(info) and getattr(v, "__module__", None) == mname:
                try:
                    ci = info()
                    containers.append((f"{mname}.{name}()", _CacheInfo(ci.currsize)))
                except Exception:
                    pass
    skip = set(nodes)
    out = []
    for path, c in containers:
        if isinstance(c, _CacheInfo):
            out.append({"path": path, "n": c.n, "mb": None})
            continue
        try:
            n = _container_len(c) or 0
            b = estimate(c, skip)
        except Exception:  # changed while sampled (another thread): skip it this time
            continue
        out.append({"path": path, "n": n, "mb": round(b / 1e6, 2)})
    out.sort(key=lambda e: (-(e["mb"] or 0.0), -e["n"], e["path"]))
    return out


class _CacheInfo:
    __slots__ = ("n",)

    def __init__(self, n: int):
        self.n = int(n)


class _MallInfo2(ctypes.Structure):
    _fields_ = [(f, ctypes.c_size_t) for f in ("arena", "ordblks", "smblks", "hblks", "hblkhd", "usmblks",
                                               "fsmblks", "uordblks", "fordblks", "keepcost")]


def mallinfo() -> dict[str, float] | None:
    """glibc's heap (Linux, glibc >= 2.33): MB in use, free in its arenas, mmapped; None elsewhere
    (macOS: ``malloc_zone_statistics``, not read here)."""
    if not sys.platform.startswith("linux"):
        return None
    try:
        fn = ctypes.CDLL("libc.so.6").mallinfo2
    except (OSError, AttributeError):
        return None
    fn.restype = _MallInfo2
    m = fn()
    return {"heap_mb": round(m.arena / 1e6, 1), "in_use_mb": round(m.uordblks / 1e6, 1),
            "free_mb": round(m.fordblks / 1e6, 1), "mmap_mb": round(m.hblkhd / 1e6, 1)}


_PYMALLOC = {
    "arenas": re.compile(r"# arenas allocated current\s*=\s*([\d,]+)"),
    "arenas_highwater": re.compile(r"# arenas highwater mark\s*=\s*([\d,]+)"),
    "live_blocks_b": re.compile(r"bytes in allocated blocks\s*=\s*([\d,]+)"),
    "free_blocks_b": re.compile(r"bytes in available blocks\s*=\s*([\d,]+)"),
    "unused_pools": re.compile(r"(\d[\d,]*) unused pools \*"),
}


def pymalloc() -> dict[str, float] | None:
    """CPython's small-object allocator (``sys._debugmallocstats``, written to the C stderr, read
    back from a temporary file; about a millisecond): arenas (1 MiB each on 64-bit) now and at
    most, MB in live blocks, MB in free blocks of used pools. Arena MB minus live MB is what it
    holds beyond its live objects."""
    fn = getattr(sys, "_debugmallocstats", None)
    if fn is None:
        return None
    try:
        sys.stderr.flush()
        saved = os.dup(2)
        with tempfile.TemporaryFile() as f:
            os.dup2(f.fileno(), 2)
            try:
                fn()
            finally:
                os.dup2(saved, 2)
                os.close(saved)
            f.seek(0)
            text = f.read().decode("utf-8", "replace")
    except OSError:
        return None
    out: dict[str, float] = {}
    for key, rx in _PYMALLOC.items():
        m = rx.search(text)
        if m:
            out[key] = float(m.group(1).replace(",", ""))
    if not out:
        return None
    arena_b = 1 << 20 if sys.maxsize > 2**32 else 1 << 18
    res = {"arenas": int(out.get("arenas", 0)), "arenas_highwater": int(out.get("arenas_highwater", 0)),
           "arenas_mb": round(out.get("arenas", 0) * arena_b / 1e6, 1),
           "live_mb": round(out.get("live_blocks_b", 0) / 1e6, 1),
           "free_in_pools_mb": round(out.get("free_blocks_b", 0) / 1e6, 1)}
    return res


def _nbytes(*arrays: Any) -> int:
    return sum(int(a.nbytes) for a in arrays if _is_ndarray(a) and a.base is None)


def exact(roots: Mapping[str, Any]) -> dict[str, Any]:
    """Counts the estimates above cannot give exactly: the WarmLP warm-start states (their
    arrays), the float cache, the vertex cache, the levels held in the order books. Each part
    is skipped when the process has no such structure."""
    out: dict[str, Any] = {}
    gap = sys.modules.get("apab.observe.gap")
    if gap is not None:
        out["lp_float_cache"] = {"n": len(gap._FLOAT_CACHE), "mb": round(gap._float_bytes / 1e6, 2),
                                 "cap_mb": round(gap._LP_FLOAT_BYTES / 1e6, 1)}
        vc = gap._VERTEX_CACHE
        out["vertex_cache"] = {"n": len(vc), "mb": round(sum(_nbytes(*v) for v in list(vc.values())) / 1e6, 2)}
    for name, rt in roots.items():
        observer = getattr(rt, "observer", None)
        rels = getattr(observer, "_rels", None)
        if isinstance(rels, dict):
            n_rel = n_states = 0
            b = 0
            for rel in list(rels.values()):
                states = getattr(getattr(rel, "gap", None), "_lp_states", None)
                if states:
                    n_rel += 1
                    for st in list(states.values()):
                        n_states += 1
                        b += _nbytes(st.a8, st.binv, st.fb, st.d_y, st.d_s, st._x)
            out[f"{name}.lp_states"] = {"relationships": n_rel, "states": n_states, "mb": round(b / 1e6, 2)}
        store = getattr(rt, "store", None)
        books = getattr(store, "_books", None)
        if isinstance(books, dict):
            levels = sum(len(bk.bids) + len(bk.asks) for bk in list(books.values()))
            out[f"{name}.book_levels"] = {"books": len(books), "levels": levels}
    return out


def snapshot(roots: Mapping[str, Any], *, top: int = TOP) -> dict[str, Any]:
    """One event's fields (module docstring)."""
    from apab.observe.status import memory_mb  # noqa: PLC0415

    t0 = time.perf_counter()
    rows = structures(roots)
    try:
        known = exact(roots)
    except Exception:  # changed while read: next time
        known = {}
    walk_s = time.perf_counter() - t0
    listed = [r for r in rows if (r["mb"] or 0.0) * 1e6 >= MIN_REPORT_BYTES or r["n"] >= MIN_REPORT_N][:top]
    mem = memory_mb()
    alloc: dict[str, Any] = {"py_blocks": sys.getallocatedblocks()}
    pm = pymalloc()
    if pm is not None:
        alloc["pymalloc"] = pm
    mi = mallinfo()
    if mi is not None:
        alloc["glibc"] = mi
    live = (pm or {}).get("live_mb", 0.0) + (mi or {}).get("in_use_mb", 0.0)  # (glibc: numpy, large objects)
    alloc["live_mb"] = round(live, 1) if (pm or mi) else None
    rss = mem.get("rss_mb")
    alloc["beyond_live_mb"] = round(rss - live, 1) if isinstance(rss, int | float) and (pm or mi) else None
    return {"rss_mb": rss, "peak_rss_mb": mem.get("peak_rss_mb"), "alloc": alloc,
            "gc": list(gc.get_count()), "structures": listed, "exact": known, "walk_ms": round(walk_s * 1000, 1)}


class MemoryLog:
    """Logs a :func:`snapshot` of ``roots()`` every ``every_s`` (0: never) when :meth:`maybe` is
    called (from the process's periodic tick, on its event loop). Never raises."""

    def __init__(self, label: str, roots: Callable[[], Mapping[str, Any]], every_s: float,
                 clock: Callable[[], float] = time.monotonic):
        self.label = label
        self._roots = roots
        self.every_s = max(0.0, float(every_s or 0.0))
        self._clock = clock
        self._next: float | None = None
        self.logged = 0

    @classmethod
    def for_settings(cls, settings: Any, label: str, roots: Callable[[], Mapping[str, Any]],
                     clock: Callable[[], float] = time.monotonic) -> MemoryLog:
        every = getattr(getattr(settings, "observe", None), "debug_memory_every_s", 0.0)
        return cls(label, roots, every if isinstance(every, int | float) else 0.0, clock)

    def maybe(self, now: float | None = None) -> dict[str, Any] | None:
        if self.every_s <= 0:
            return None
        now = self._clock() if now is None else now
        if self._next is None:  # the first one after one period (the start's high water passed)
            self._next = now + self.every_s
            return None
        if now < self._next:
            return None
        self._next = now + self.every_s
        try:
            doc = snapshot(self._roots())
        except Exception:
            log.exception("memory structures: the walk failed")
            return None
        self.logged += 1
        try:
            top = doc["structures"][0] if doc["structures"] else {}
            log.info("memory structures (%s): rss %s MB, live %s MB, largest %s %s MB (estimated), walk %s ms",
                     self.label, doc["rss_mb"], doc["alloc"].get("live_mb"), top.get("path", "-"), top.get("mb", "-"),
                     doc["walk_ms"],
                     extra={"event": "memory_structures", "proc": self.label, "pid": os.getpid(), **doc})
        except Exception:
            log.exception("memory structures: the log line failed")
        return doc

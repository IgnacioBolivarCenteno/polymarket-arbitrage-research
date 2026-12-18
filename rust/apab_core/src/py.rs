//! The Python binding: `apab_core.Core` (see `apab/polymarket/books_core.py` for its user).

use std::sync::{Mutex, MutexGuard};

use pyo3::exceptions::{PyKeyError, PyRecursionError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyFloat, PyList, PySet, PyString, PyTuple};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::frame;
use crate::num;
use crate::store::{Gid, State, Tok};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

struct SideCache {
    gen: u64,
    tuple: Py<PyTuple>,
    vals: Vec<(f64, f64)>,
}

pub(crate) struct SnapCache {
    pub(crate) gen: u64,
    pub(crate) snap: Py<PyAny>,
}

#[derive(Default)]
pub(crate) struct Caches {
    names: Vec<Option<Py<PyString>>>,
    pub(crate) snaps: FxHashMap<Tok, SnapCache>,
    bids: FxHashMap<Tok, SideCache>,
    asks: FxHashMap<Tok, SideCache>,
    pub(crate) mirror: FxHashMap<Tok, (Py<PyAny>, Py<PyAny>)>,
}

/// Assets of a feed group as last read from its connection's dict: (generation, tokens).
#[derive(Default)]
struct AssetsCache {
    by_gid: FxHashMap<Gid, (u64, FxHashSet<Tok>)>,
}

#[pyclass(frozen, module = "apab_core")]
pub struct Core {
    pub(crate) st: Mutex<State>,
    pub(crate) cache: Mutex<Caches>,
    assets: Mutex<AssetsCache>,
    groups: Py<PyDict>,
    group_objs: Mutex<Vec<Py<PyAny>>>,
    clock: Py<PyAny>,
    wall_ms: Py<PyAny>,
    level_cls: Py<PyAny>,
    snap_cls: Py<PyAny>,
    meta_cls: Py<PyAny>,
    side_buy: Py<PyAny>,
    side_sell: Py<PyAny>,
    side_cls: Py<PyAny>,
}

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Python's `float(x)`.
fn pyfloat(x: &Bound<'_, PyAny>) -> PyResult<f64> {
    if let Ok(f) = x.cast_exact::<PyFloat>() {
        return Ok(f.value());
    }
    let f = x.py().get_type::<PyFloat>().call1((x,))?;
    f.extract::<f64>()
}

fn opt_float(x: Option<&Bound<'_, PyAny>>) -> PyResult<Option<f64>> {
    match x {
        None => Ok(None),
        Some(v) if v.is_none() => Ok(None),
        Some(v) => Ok(Some(pyfloat(v)?)),
    }
}

fn opt_int(x: Option<&Bound<'_, PyAny>>) -> PyResult<Option<i64>> {
    match x {
        None => Ok(None),
        Some(v) if v.is_none() => Ok(None),
        Some(v) => Ok(Some(v.extract::<i64>()?)),
    }
}

fn strs(xs: &Bound<'_, PyAny>) -> PyResult<Vec<String>> {
    let mut out = Vec::new();
    for x in xs.try_iter()? {
        out.push(x?.extract::<String>()?);
    }
    Ok(out)
}

impl Core {
    pub(crate) fn now(&self, py: Python<'_>) -> PyResult<f64> {
        self.clock.bind(py).call0()?.extract::<f64>()
    }

    /// Intern a token (and its Python name). Lock order: state, then caches.
    fn intern(&self, py: Python<'_>, st: &mut State, name: &str) -> Tok {
        if let Some(t) = st.find(name) {
            return t;
        }
        let t = st.tok(name);
        let mut c = lock(&self.cache);
        if c.names.len() <= t as usize {
            c.names.resize_with(t as usize + 1, || None);
        }
        c.names[t as usize] = Some(PyString::new(py, name).unbind());
        t
    }

    fn name<'py>(&self, py: Python<'py>, t: Tok) -> Bound<'py, PyString> {
        let c = lock(&self.cache);
        c.names[t as usize].as_ref().expect("interned").bind(py).clone()
    }

    fn gid(&self, py: Python<'_>, group: &Bound<'_, PyAny>) -> PyResult<Gid> {
        let d = self.groups.bind(py);
        if let Some(v) = d.get_item(group)? {
            return v.extract::<Gid>();
        }
        let g = d.len() as Gid;
        d.set_item(group, g)?;
        lock(&self.group_objs).push(group.clone().unbind());
        Ok(g)
    }

    fn known_gid(&self, py: Python<'_>, group: &Bound<'_, PyAny>) -> PyResult<Option<Gid>> {
        match self.groups.bind(py).get_item(group)? {
            Some(v) => Ok(Some(v.extract::<Gid>()?)),
            None => Ok(None),
        }
    }

    fn toks(&self, py: Python<'_>, names: &[String]) -> Vec<Tok> {
        let mut st = lock(&self.st);
        names.iter().map(|n| self.intern(py, &mut st, n)).collect()
    }

    /// The (cached) BookSnapshot of a SOURCE token holding a snapshot, else None.
    fn snapshot<'py>(&self, py: Python<'py>, t: Tok) -> PyResult<Option<Bound<'py, PyAny>>> {
        struct Need {
            snap_gen: u64,
            bid_gen: u64,
            ask_gen: u64,
            bids: Option<Vec<(f64, f64)>>,
            asks: Option<Vec<(f64, f64)>>,
            exchange_ts_ms: Option<i64>,
            received: f64,
            tick: Option<f64>,
            mos: Option<f64>,
            hash: Option<String>,
        }
        let need;
        let (old_bids, old_asks);
        {
            let mut st = lock(&self.st);
            let Some(b) = st.slots.get_mut(t as usize).and_then(|s| s.book.as_mut()) else { return Ok(None) };
            if !b.has_snapshot {
                return Ok(None);
            }
            let mut c = lock(&self.cache);
            if let Some(sc) = c.snaps.get(&t) {
                if sc.gen == b.snap_gen {
                    return Ok(Some(sc.snap.bind(py).clone()));
                }
            }
            b.bid_listed = true;
            b.ask_listed = true;
            let bid_ok = c.bids.get(&t).is_some_and(|x| x.gen == b.bid_gen);
            let ask_ok = c.asks.get(&t).is_some_and(|x| x.gen == b.ask_gen);
            need = Need {
                snap_gen: b.snap_gen, bid_gen: b.bid_gen, ask_gen: b.ask_gen,
                bids: if bid_ok { None } else { Some(b.bids.clone()) },
                asks: if ask_ok { None } else { Some(b.asks.clone()) },
                exchange_ts_ms: b.exchange_ts_ms, received: b.validated_mono, tick: b.tick_size,
                mos: b.min_order_size, hash: b.book_hash.clone(),
            };
            old_bids = c.bids.remove(&t);
            old_asks = c.asks.remove(&t);
        }
        // Python objects, built with no lock held
        let side = |vals: Option<Vec<(f64, f64)>>, old: Option<SideCache>, gen: u64| -> PyResult<SideCache> {
            match vals {
                None => Ok(old.expect("cached side")),
                Some(vals) => {
                    let old_items: Vec<(f64, f64, Py<PyAny>)> = match &old {
                        Some(o) => o.vals.iter().zip(o.tuple.bind(py).iter())
                            .map(|(&(p, s), obj)| (p, s, obj.unbind())).collect(),
                        None => Vec::new(),
                    };
                    let mut reuse: FxHashMap<(u64, u64), Py<PyAny>> = FxHashMap::default();
                    for (p, s, o) in old_items {
                        reuse.insert((p.to_bits(), s.to_bits()), o);
                    }
                    let lv = self.level_cls.bind(py);
                    let mut items: Vec<Bound<'_, PyAny>> = Vec::with_capacity(vals.len());
                    for &(p, s) in &vals {
                        match reuse.remove(&(p.to_bits(), s.to_bits())) {
                            Some(o) => items.push(o.into_bound(py)),
                            None => items.push(lv.call1((p, s))?),
                        }
                    }
                    Ok(SideCache { gen, tuple: PyTuple::new(py, items)?.unbind(), vals })
                }
            }
        };
        let bids = side(need.bids, old_bids, need.bid_gen)?;
        let asks = side(need.asks, old_asks, need.ask_gen)?;
        let name = self.name(py, t);
        let snap = self.snap_cls.bind(py).call1((name, bids.tuple.bind(py), asks.tuple.bind(py), need.exchange_ts_ms,
                                                  need.received, need.tick, need.mos, need.hash))?;
        {
            let st = lock(&self.st);
            let b = st.book(t);
            let mut c = lock(&self.cache);
            if let Some(b) = b {
                if b.bid_gen == bids.gen {
                    c.bids.insert(t, bids);
                }
                if b.ask_gen == asks.gen {
                    c.asks.insert(t, asks);
                }
                if b.snap_gen == need.snap_gen {
                    c.snaps.insert(t, SnapCache { gen: need.snap_gen, snap: snap.clone().unbind() });
                }
            }
        }
        Ok(Some(snap))
    }

    /// `_mirrored(d, src)`: the derived snapshot, cached while the source snapshot is the same object.
    fn mirrored<'py>(&self, py: Python<'py>, d: Tok, src: Option<Bound<'py, PyAny>>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let Some(src) = src else { return Ok(None) };
        {
            let c = lock(&self.cache);
            if let Some((s, snap)) = c.mirror.get(&d) {
                if s.bind(py).is(&src) {
                    return Ok(Some(snap.bind(py).clone()));
                }
            }
        }
        let lv = self.level_cls.bind(py);
        let flip_side = |side: Bound<'py, PyAny>| -> PyResult<Bound<'py, PyTuple>> {
            let mut items = Vec::new();
            for l in side.try_iter()? {
                let l = l?;
                let p: f64 = l.getattr("price")?.extract()?;
                items.push(lv.call1((num::flip(p), l.getattr("size")?))?);
            }
            PyTuple::new(py, items)
        };
        let bids = flip_side(src.getattr("asks")?)?;
        let asks = flip_side(src.getattr("bids")?)?;
        let snap = self.snap_cls.bind(py).call1((self.name(py, d), bids, asks, src.getattr("exchange_ts_ms")?,
                                                  src.getattr("received_mono")?, src.getattr("tick_size")?,
                                                  src.getattr("min_order_size")?, py.None()))?;
        lock(&self.cache).mirror.insert(d, (src.clone().unbind(), snap.clone().unbind()));
        Ok(Some(snap))
    }

    pub(crate) fn get_depth<'py>(&self, py: Python<'py>, t: Tok, depth: usize) -> PyResult<Option<Bound<'py, PyAny>>> {
        let src = lock(&self.st).source_of(t);
        if let Some(src) = src {
            if depth > 900 {
                return Err(PyRecursionError::new_err("maximum recursion depth exceeded (mirror cycle)"));
            }
            let s = self.get_depth(py, src, depth + 1)?;
            return self.mirrored(py, t, s);
        }
        self.snapshot(py, t)
    }

    /// fresh_entry's (snapshot or None, sign of life or -inf), recursing along mirrors as Python does.
    fn fresh_depth<'py>(&self, py: Python<'py>, t: Tok, max_silence_ms: f64, now: f64, depth: usize
    ) -> PyResult<(Option<Bound<'py, PyAny>>, f64)> {
        let (src, alive) = {
            let st = lock(&self.st);
            match st.source_of(t) {
                Some(s) => (Some(s), None),
                None => (None, st.fresh_alive(t, max_silence_ms, now)),
            }
        };
        if let Some(src) = src {
            if depth > 900 {
                return Err(PyRecursionError::new_err("maximum recursion depth exceeded (mirror cycle)"));
            }
            let (snap, alive) = self.fresh_depth(py, src, max_silence_ms, now, depth + 1)?;
            return Ok((self.mirrored(py, t, snap)?, alive));
        }
        match alive {
            None => Ok((None, f64::NEG_INFINITY)),
            Some(a) => Ok((self.snapshot(py, t)?, a)),
        }
    }

    fn find(&self, name: &str) -> Option<Tok> {
        lock(&self.st).find(name)
    }

    /// The snapshot `get(t)` would return when it is already built (cached for its current
    /// generation, along the mirrors), else None; makes no Python object. Called holding `st`
    /// and `c` (lock order: state, then caches).
    pub(crate) fn cached_get<'py>(py: Python<'py>, st: &State, c: &Caches, t: Tok, depth: usize) -> Option<Bound<'py, PyAny>> {
        if let Some(src) = st.source_of(t) {
            if depth > 900 {
                return None;
            }
            let s = Core::cached_get(py, st, c, src, depth + 1)?;
            let (from, snap) = c.mirror.get(&t)?;
            return if from.bind(py).is(&s) { Some(snap.bind(py).clone()) } else { None };
        }
        let b = st.book(t)?;
        if !b.has_snapshot {
            return None;
        }
        let sc = c.snaps.get(&t)?;
        if sc.gen == b.snap_gen { Some(sc.snap.bind(py).clone()) } else { None }
    }

    fn top_tuple<'py>(py: Python<'py>, top: Option<(Option<f64>, Option<f64>)>) -> PyResult<Bound<'py, PyAny>> {
        match top {
            None => Ok(py.None().into_bound(py)),
            Some((b, a)) => Ok((b, a).into_pyobject(py)?.into_any()),
        }
    }
}

#[pymethods]
impl Core {
    #[new]
    #[allow(clippy::too_many_arguments)]
    fn new(py: Python<'_>, clock: Py<PyAny>, wall_ms: Py<PyAny>, usable_silence_ms: f64, load_tau_s: f64,
           level_cls: Py<PyAny>, snap_cls: Py<PyAny>, meta_cls: Py<PyAny>, side_cls: Py<PyAny>) -> PyResult<Self> {
        let mut st = State::new();
        st.usable_silence_ms = usable_silence_ms;
        st.load_tau_s = load_tau_s;
        let side_buy = side_cls.bind(py).getattr("BUY")?.unbind();
        let side_sell = side_cls.bind(py).getattr("SELL")?.unbind();
        Ok(Core {
            st: Mutex::new(st),
            cache: Mutex::new(Caches::default()),
            assets: Mutex::new(AssetsCache::default()),
            groups: PyDict::new(py).unbind(),
            group_objs: Mutex::new(Vec::new()),
            clock, wall_ms, level_cls, snap_cls, meta_cls, side_buy, side_sell, side_cls,
        })
    }

    #[getter]
    fn get_usable_silence_ms(&self) -> f64 {
        lock(&self.st).usable_silence_ms
    }
    #[setter]
    fn set_usable_silence_ms(&self, v: f64) {
        lock(&self.st).usable_silence_ms = v;
    }
    #[getter]
    fn get_load_tau_s(&self) -> f64 {
        lock(&self.st).load_tau_s
    }
    #[setter]
    fn set_load_tau_s(&self, v: f64) {
        lock(&self.st).load_tau_s = v;
    }
    #[getter]
    fn get_ts_backwards(&self) -> i64 {
        lock(&self.st).ts_backwards
    }
    #[setter]
    fn set_ts_backwards(&self, v: i64) {
        lock(&self.st).ts_backwards = v;
    }
    #[getter]
    fn get_epoch(&self) -> i64 {
        lock(&self.st).epoch
    }
    #[setter]
    fn set_epoch(&self, v: i64) {
        lock(&self.st).epoch = v;
    }

    // ------------------------------------------------------------------ updates
    /// Returns whether the listeners are to be called for the token.
    #[pyo3(signature = (token_id, bids, asks, exchange_ts_ms=None, tick_size=None, min_order_size=None, book_hash=None, mark_alive=true))]
    #[allow(clippy::too_many_arguments)]
    fn apply_snapshot(&self, py: Python<'_>, token_id: &str, bids: &Bound<'_, PyAny>, asks: &Bound<'_, PyAny>,
                      exchange_ts_ms: Option<&Bound<'_, PyAny>>, tick_size: Option<&Bound<'_, PyAny>>,
                      min_order_size: Option<&Bound<'_, PyAny>>, book_hash: Option<&Bound<'_, PyAny>>,
                      mark_alive: bool) -> PyResult<bool> {
        let t = self.toks(py, &[token_id.to_string()])[0];
        if lock(&self.st).is_derived(t) {
            return Ok(false);
        }
        let conv = |levels: &Bound<'_, PyAny>| -> PyResult<Vec<(f64, f64)>> {
            let mut out = Vec::new();
            for item in levels.try_iter()? {
                let item = item?;
                let mut it = item.try_iter()?;
                let p = it.next().ok_or_else(|| PyValueError::new_err("not enough values to unpack (expected 2, got 0)"))??;
                let s = it.next().ok_or_else(|| PyValueError::new_err("not enough values to unpack (expected 2, got 1)"))??;
                if it.next().is_some() {
                    return Err(PyValueError::new_err("too many values to unpack (expected 2)"));
                }
                out.push((pyfloat(&p)?, pyfloat(&s)?));
            }
            Ok(out)
        };
        let b = conv(bids)?;
        let a = conv(asks)?;
        let ts = opt_int(exchange_ts_ms)?;
        let tick = opt_float(tick_size)?;
        let mos = opt_float(min_order_size)?;
        let hash = match book_hash {
            None => None,
            Some(h) if h.is_none() => None,
            Some(h) => Some(h.extract::<String>()?),
        };
        let now = self.now(py)?;
        let mut notes = Vec::new();
        lock(&self.st).apply_snapshot(t, &b, &a, ts, tick, mos, hash, mark_alive, now, &mut notes);
        Ok(!notes.is_empty())
    }

    /// Returns None (nothing to notify) or (token to notify, the dirty reason to log or None).
    #[pyo3(signature = (token_id, side, price, size, exchange_ts_ms=None))]
    fn apply_level<'py>(&self, py: Python<'py>, token_id: &str, side: &Bound<'py, PyAny>, price: &Bound<'py, PyAny>,
                        size: &Bound<'py, PyAny>, exchange_ts_ms: Option<&Bound<'py, PyAny>>
    ) -> PyResult<Option<(Bound<'py, PyString>, Option<String>)>> {
        let t = self.toks(py, &[token_id.to_string()])[0];
        let dirty = |reason: String| -> Option<(Tok, Option<String>)> {
            let mut st = lock(&self.st);
            let mut notes = Vec::new();
            let mut logs = Vec::new();
            st.mark_dirty(t, reason, &mut notes, &mut logs);
            let src = notes[0];
            Some((src, logs.pop().map(|x| x.1)))
        };
        let held = {
            let st = lock(&self.st);
            let ok = matches!(st.book(t), Some(b) if b.has_snapshot);
            if !ok && st.is_derived(t) {
                return Ok(None);
            }
            ok
        };
        let r = if !held {
            dirty("delta before snapshot".to_string())
        } else {
            let p = pyfloat(price)?;
            let s = pyfloat(size)?;
            if !(p.is_finite() && s.is_finite()) || s < 0.0 {
                dirty(format!("invalid level {}/{}", price.repr()?, size.repr()?))
            } else {
                let buy = if side.is(self.side_buy.bind(py)) {
                    true
                } else if side.is(self.side_sell.bind(py)) {
                    false
                } else {
                    let s2 = self.side_cls.bind(py).call1((side,))?;
                    s2.is(self.side_buy.bind(py))
                };
                let ts = opt_int(exchange_ts_ms)?;
                let now = self.now(py)?;
                let mut notes = Vec::new();
                let mut logs = Vec::new();
                let _ = lock(&self.st).apply_level(t, buy, p, s, ts, now, &mut notes, &mut logs);
                Some((t, None))
            }
        };
        Ok(r.map(|(tok, reason)| (self.name(py, tok), reason)))
    }

    fn set_tick_size(&self, py: Python<'_>, token_id: &str, tick_size: &Bound<'_, PyAny>) -> PyResult<bool> {
        let Some(t) = self.find(token_id) else { return Ok(false) };
        if lock(&self.st).book(t).is_none() {
            return Ok(false);
        }
        let tick = pyfloat(tick_size)?;
        let mut notes = Vec::new();
        lock(&self.st).set_tick_size(t, tick, &mut notes);
        let _ = py;
        Ok(!notes.is_empty())
    }

    /// Returns (the token notified: the source of a derived one, whether it became dirty now).
    fn mark_dirty<'py>(&self, py: Python<'py>, token_id: &str, reason: String) -> PyResult<(Bound<'py, PyString>, bool)> {
        let t = self.toks(py, &[token_id.to_string()])[0];
        let mut notes = Vec::new();
        let mut logs = Vec::new();
        lock(&self.st).mark_dirty(t, reason, &mut notes, &mut logs);
        Ok((self.name(py, notes[0]), !logs.is_empty()))
    }

    fn mark_pending(&self, token_id: &str, reason: String) -> bool {
        match self.find(token_id) {
            None => false,
            Some(t) => lock(&self.st).mark_pending(t, reason),
        }
    }

    fn clear_pending(&self, token_id: &str) -> bool {
        match self.find(token_id) {
            None => false,
            Some(t) => lock(&self.st).clear_pending(t, &mut Vec::new()),
        }
    }

    fn is_pending(&self, token_id: &str) -> bool {
        self.find(token_id).is_some_and(|t| lock(&self.st).is_pending(t))
    }

    fn mark_feed_alive(&self, py: Python<'_>, token_ids: &Bound<'_, PyAny>) -> PyResult<()> {
        let names = strs(token_ids)?;
        let now = self.now(py)?;
        let ts = self.toks(py, &names);
        lock(&self.st).mark_feed_alive(&ts, now);
        Ok(())
    }

    fn join_feed_group(&self, py: Python<'_>, token_ids: &Bound<'_, PyAny>, group: &Bound<'_, PyAny>) -> PyResult<()> {
        let names = strs(token_ids)?;
        let g = self.gid(py, group)?;
        let ts = self.toks(py, &names);
        lock(&self.st).join_feed_group(&ts, g);
        Ok(())
    }

    fn mark_group_alive(&self, py: Python<'_>, group: &Bound<'_, PyAny>) -> PyResult<()> {
        let g = self.gid(py, group)?;
        let now = self.now(py)?;
        lock(&self.st).mark_group_alive(g, now);
        Ok(())
    }

    fn forget_feed_group(&self, py: Python<'_>, group: &Bound<'_, PyAny>) -> PyResult<()> {
        let g = self.gid(py, group)?;
        lock(&self.st).forget_feed_group(g);
        Ok(())
    }

    fn mark_validated(&self, py: Python<'_>, token_ids: &Bound<'_, PyAny>) -> PyResult<()> {
        let now = self.now(py)?;
        let names = strs(token_ids)?;
        let ts = self.toks(py, &names);
        lock(&self.st).mark_validated(&ts, now);
        Ok(())
    }

    /// Returns (the tokens notified, in order; how many became dirty now; the first of them).
    fn mark_feed_down<'py>(&self, py: Python<'py>, token_ids: Vec<String>
    ) -> PyResult<(Bound<'py, PyList>, usize, Option<Bound<'py, PyString>>)> {
        let ts = self.toks(py, &token_ids);
        let mut notes = Vec::new();
        let newly = lock(&self.st).mark_feed_down(&ts, &mut notes);
        let first = newly.first().map(|&t| self.name(py, t));
        let names: Vec<Bound<'py, PyString>> = ts.iter().map(|&t| self.name(py, t)).collect();
        Ok((PyList::new(py, names)?, newly.len(), first))
    }

    fn forget(&self, py: Python<'_>, token_ids: Vec<String>) -> PyResult<()> {
        let ts = self.toks(py, &token_ids);
        lock(&self.st).forget(&ts);
        let mut c = lock(&self.cache);
        for t in ts {
            c.snaps.remove(&t);
            c.bids.remove(&t);
            c.asks.remove(&t);
        }
        Ok(())
    }

    // ------------------------------------------------------------------ reads
    fn now_py(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.clock.bind(py).call0().map(|x| x.unbind())
    }

    fn get<'py>(&self, py: Python<'py>, token_id: &str) -> PyResult<Option<Bound<'py, PyAny>>> {
        match self.find(token_id) {
            None => Ok(None),
            Some(t) => self.get_depth(py, t, 0),
        }
    }

    fn get_fresh<'py>(&self, py: Python<'py>, token_id: &str, max_silence_ms: f64) -> PyResult<Option<Bound<'py, PyAny>>> {
        match self.find(token_id) {
            None => Ok(None),
            Some(t) => {
                let now = self.now(py)?;
                Ok(self.fresh_depth(py, t, max_silence_ms, now, 0)?.0)
            }
        }
    }

    fn fresh_entry<'py>(&self, py: Python<'py>, token_id: &str, max_silence_ms: f64) -> PyResult<(Option<Bound<'py, PyAny>>, f64)> {
        match self.find(token_id) {
            None => Ok((None, f64::NEG_INFINITY)),
            Some(t) => {
                let now = self.now(py)?;
                self.fresh_depth(py, t, max_silence_ms, now, 0)
            }
        }
    }

    /// `[fresh_entry(t, max_silence_ms) for t in token_ids]` in one call (one clock read).
    fn fresh_entries<'py>(&self, py: Python<'py>, token_ids: &Bound<'py, PyAny>, max_silence_ms: f64) -> PyResult<Bound<'py, PyList>> {
        let now = self.now(py)?;
        let out = PyList::empty(py);
        for name in token_ids.try_iter()? {
            let name = name?;
            let name: &str = &name.extract::<String>()?;
            let e = match self.find(name) {
                None => (None, f64::NEG_INFINITY),
                Some(t) => self.fresh_depth(py, t, max_silence_ms, now, 0)?,
            };
            out.append(e)?;
        }
        Ok(out)
    }

    fn has_snapshot(&self, token_id: &str) -> bool {
        self.find(token_id).is_some_and(|t| lock(&self.st).has_snapshot(t))
    }

    fn top<'py>(&self, py: Python<'py>, token_id: &str) -> PyResult<Bound<'py, PyAny>> {
        let top = match self.find(token_id) {
            None => None,
            Some(t) => lock(&self.st).top(t).map_err(|_| PyRecursionError::new_err("maximum recursion depth exceeded"))?,
        };
        Core::top_tuple(py, top)
    }

    /// `[top(t) for t in token_ids]` in one call.
    fn tops<'py>(&self, py: Python<'py>, token_ids: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyList>> {
        let names = strs(token_ids)?;
        let tops: Vec<Option<(Option<f64>, Option<f64>)>> = {
            let st = lock(&self.st);
            let mut v = Vec::with_capacity(names.len());
            for n in &names {
                v.push(match st.find(n) {
                    None => None,
                    Some(t) => st.top(t).map_err(|_| PyRecursionError::new_err("maximum recursion depth exceeded"))?,
                });
            }
            v
        };
        let out = PyList::empty(py);
        for t in tops {
            out.append(Core::top_tuple(py, t)?)?;
        }
        Ok(out)
    }

    fn silence_ms(&self, py: Python<'_>, token_id: &str) -> PyResult<Option<f64>> {
        let now = self.now(py)?;
        Ok(self.find(token_id).and_then(|t| lock(&self.st).silence_ms(t, now)))
    }

    fn update_age_ms(&self, py: Python<'_>, token_id: &str) -> PyResult<Option<f64>> {
        let now = self.now(py)?;
        Ok(self.find(token_id).and_then(|t| lock(&self.st).update_age_ms(t, now)))
    }

    fn is_dirty(&self, token_id: &str) -> bool {
        match self.find(token_id) {
            None => true,
            Some(t) => lock(&self.st).is_dirty(t),
        }
    }

    fn count_unusable(&self, token_ids: &Bound<'_, PyAny>) -> PyResult<(i64, i64)> {
        let names = strs(token_ids)?;
        let st = lock(&self.st);
        let (mut dirty, mut pending) = (0, 0);
        for n in &names {
            let t = st.find(n);
            if t.is_some_and(|t| st.is_pending(t)) {
                pending += 1;
            }
            let src = t.map(|t| st.source_of(t).unwrap_or(t));
            let d = match src.and_then(|s| st.book(s)) {
                None => true,
                Some(b) => !b.has_snapshot || b.dirty.is_some() || b.awaiting_feed_snapshot || b.pending.is_some(),
            };
            if d {
                dirty += 1;
            }
        }
        Ok((dirty, pending))
    }

    fn tokens<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PySet>> {
        let ts: Vec<Tok> = {
            let st = lock(&self.st);
            (0..st.slots.len() as Tok).filter(|&t| st.slots[t as usize].book.is_some()).collect()
        };
        PySet::new(py, ts.into_iter().map(|t| self.name(py, t)))
    }

    fn usable(&self, py: Python<'_>, token_id: &str) -> PyResult<bool> {
        let now = self.now(py)?;
        Ok(self.find(token_id).is_some_and(|t| lock(&self.st).usable(t, now)))
    }

    fn unusable_reason(&self, py: Python<'_>, token_id: &str) -> PyResult<Option<&'static str>> {
        let now = self.now(py)?;
        Ok(match self.find(token_id) {
            None => Some("unknown"),
            Some(t) => lock(&self.st).unusable_reason(t, now),
        })
    }

    fn meta<'py>(&self, py: Python<'py>, token_id: &str) -> PyResult<Option<Bound<'py, PyAny>>> {
        let Some(t0) = self.find(token_id) else { return Ok(None) };
        let now = self.now(py)?;
        let wall: f64 = self.wall_ms.bind(py).call0()?.extract()?;
        let row = {
            let st = lock(&self.st);
            let t = st.source_of(t0).unwrap_or(t0);
            let Some(mut state) = st.state(t, now) else { return Ok(None) };
            if state == "ok" && !st.usable(t, now) {
                state = "unknown";
            }
            let s = &st.slots[t as usize];
            let b = s.book.as_ref();
            let group = s.group.map(|x| x.0);
            let up = group.and_then(|g| st.group_up(g));
            let snap = b.filter(|b| b.has_snapshot).and_then(|b| b.snapshot_mono);
            let pos = |x: f64| if x > 0.0 { x } else { 0.0 };
            (
                b.and_then(|b| b.exchange_ts_ms),
                b.and_then(|b| b.changed_mono).map(|c| (wall - (now - c) * 1000.0).trunc() as i64),
                group.and_then(|g| st.group_lag(g)),
                up.map(|u| pos((now - u) * 1000.0)),
                snap.map(|x| pos((now - x) * 1000.0)),
                state,
            )
        };
        let m = self.meta_cls.bind(py).call1((token_id, row.0, row.1, row.2, row.3, row.4, row.5))?;
        Ok(Some(m))
    }

    /// The groups to add to the drained set (see `State::drain_flips`), as the group objects.
    fn drain_flips<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let now = self.now(py)?;
        let gs = lock(&self.st).drain_flips(now);
        let objs = lock(&self.group_objs);
        PyList::new(py, gs.into_iter().map(|g| objs[g as usize].bind(py).clone()))
    }

    /// The `_usab.add` calls logged since the last call, in order.
    fn take_usab<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let ts = lock(&self.st).take_usab();
        PyList::new(py, ts.into_iter().map(|t| self.name(py, t)))
    }

    #[pyo3(signature = (group, lag_ms, lagging=None))]
    fn set_group_lag(&self, py: Python<'_>, group: &Bound<'_, PyAny>, lag_ms: Option<&Bound<'_, PyAny>>,
                     lagging: Option<&Bound<'_, PyAny>>) -> PyResult<bool> {
        let g = self.gid(py, group)?;
        let lag = opt_float(lag_ms)?;
        let lagging = match lagging {
            None => None,
            Some(v) if v.is_none() => None,
            Some(v) => Some(v.is_truthy()?),
        };
        Ok(lock(&self.st).set_group_lag(g, lag, lagging))
    }

    fn set_group_up(&self, py: Python<'_>, group: &Bound<'_, PyAny>, up: bool) -> PyResult<()> {
        let g = self.gid(py, group)?;
        let now = self.now(py)?;
        lock(&self.st).set_group_up(g, up, now);
        Ok(())
    }

    fn is_group_lagging(&self, py: Python<'_>, group: &Bound<'_, PyAny>) -> PyResult<bool> {
        Ok(match self.known_gid(py, group)? {
            None => false,
            Some(g) => lock(&self.st).is_group_lagging(g),
        })
    }

    // ------------------------------------------------------------------ load
    fn roll_load(&self, py: Python<'_>) -> PyResult<usize> {
        if lock(&self.st).acc_n == 0 {
            return Ok(0);
        }
        let now = self.now(py)?;
        Ok(lock(&self.st).roll_load(now))
    }

    fn token_load(&self, py: Python<'_>, token_id: &str) -> PyResult<(f64, f64, f64)> {
        let now = self.now(py)?;
        Ok(match self.find(token_id) {
            None => (0.0, 0.0, 0.0),
            Some(t) => lock(&self.st).token_load(t, now),
        })
    }

    fn load_totals<'py>(&self, py: Python<'py>, token_id: &str) -> PyResult<Bound<'py, PyAny>> {
        let rec = self.find(token_id).and_then(|t| {
            let st = lock(&self.st);
            let t = st.source_of(t).unwrap_or(t);
            st.slots[t as usize].load
        });
        Ok(match rec {
            None => (0.0, 0.0, 0.0).into_pyobject(py)?.into_any(),
            Some(r) => (r.tm, r.te, r.tb).into_pyobject(py)?.into_any(),
        })
    }

    /// The pending load counts of a token, (msgs, entries, bytes) or None.
    fn acc_get(&self, token_id: &str) -> Option<(i64, i64, f64)> {
        let t = self.find(token_id)?;
        lock(&self.st).slots[t as usize].acc.map(|a| (a.m, a.e, a.b))
    }

    fn acc_put(&self, py: Python<'_>, token_id: &str, m: i64, e: i64, b: f64) {
        let t = self.toks(py, &[token_id.to_string()])[0];
        let mut st = lock(&self.st);
        if st.slots[t as usize].acc.is_none() {
            st.acc_n += 1;
        }
        st.slots[t as usize].acc = Some(crate::store::Acc { m, e, b });
    }

    fn acc_pop(&self, token_id: &str) -> Option<(i64, i64, f64)> {
        let t = self.find(token_id)?;
        let mut st = lock(&self.st);
        let a = st.slots[t as usize].acc.take();
        if a.is_some() {
            st.acc_n -= 1;
        }
        a.map(|a| (a.m, a.e, a.b))
    }

    fn acc_clear(&self) {
        let mut st = lock(&self.st);
        for s in st.slots.iter_mut() {
            s.acc = None;
        }
        st.acc_n = 0;
    }

    fn acc_len(&self) -> usize {
        lock(&self.st).acc_n
    }

    fn acc_keys<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let ts: Vec<Tok> = {
            let st = lock(&self.st);
            (0..st.slots.len() as Tok).filter(|&t| st.slots[t as usize].acc.is_some()).collect()
        };
        PyList::new(py, ts.into_iter().map(|t| self.name(py, t)))
    }

    // ------------------------------------------------------------------ versions
    fn version_of(&self, token_id: &str, top: bool) -> Option<u64> {
        let t = self.find(token_id)?;
        let st = lock(&self.st);
        let s = &st.slots[t as usize];
        if top { s.top_version } else { s.version }
    }

    fn versions_len(&self, top: bool) -> usize {
        let st = lock(&self.st);
        st.slots.iter().filter(|s| if top { s.top_version.is_some() } else { s.version.is_some() }).count()
    }

    // ------------------------------------------------------------------ mirrors
    fn set_mirrors(&self, py: Python<'_>, pairs: Vec<(String, String)>) -> PyResult<()> {
        let mut st = lock(&self.st);
        let ps: Vec<(Tok, Tok)> = pairs.iter().map(|(d, s)| (self.intern(py, &mut st, d), self.intern(py, &mut st, s))).collect();
        st.set_mirrors(&ps);
        let keep: FxHashSet<Tok> = st.mirrors.iter().map(|x| x.0).collect();
        drop(st);
        lock(&self.cache).mirror.retain(|d, _| keep.contains(d));
        Ok(())
    }

    // ------------------------------------------------------------------ the frame path
    /// Decode and apply one message of feed group `group` (see `frame.rs`). Runs without the
    /// interpreter lock. Returns None when the message is left to the Python path (nothing was
    /// changed), else (notes [(token, calls)], resync [token], lag timestamps, pending ops
    /// [(op, token, reason)], (dirty_marks, top_dirty, pending_set, pending_cleared,
    /// pending_snapshot, deltas_without_snapshot), dirty logs [(token, reason)], other events,
    /// forwards [(kind, key | None, raw | None)]).
    #[pyo3(signature = (text, size, group, assets, assets_gen, pending=None, wanted=None, release=true))]
    #[allow(clippy::too_many_arguments)]
    fn process<'py>(&self, py: Python<'py>, text: &str, size: f64, group: &Bound<'py, PyAny>, assets: &Bound<'py, PyAny>,
                    assets_gen: u64, pending: Option<Vec<String>>, wanted: Option<Vec<String>>, release: bool
    ) -> PyResult<Option<Bound<'py, PyTuple>>> {
        let g = self.gid(py, group)?;
        let fresh = lock(&self.assets).by_gid.get(&g).is_some_and(|x| x.0 == assets_gen);
        if !fresh {
            let names = strs(assets)?;
            let ts = self.toks(py, &names);
            lock(&self.assets).by_gid.insert(g, (assets_gen, ts.into_iter().collect()));
        }
        let pend_toks: Vec<Tok> = match &pending {
            Some(p) if !p.is_empty() => {
                let st = lock(&self.st);
                p.iter().filter_map(|n| st.find(n)).collect()
            }
            _ => Vec::new(),
        };
        let now = self.now(py)?;
        let text = text.to_owned();
        let st_m = &self.st;
        let as_m = &self.assets;
        let work = move || {
            let assets = lock(as_m);
            let set = &assets.by_gid[&g].1;
            let mut st = lock(st_m);
            let w = frame::Wanted(wanted.as_deref());
            let parsed = frame::parse(&text, &st, set, &w)?;
            let mut pend: FxHashSet<Tok> = pend_toks.into_iter().collect();
            Some(frame::apply(&mut st, parsed, size, now, &mut pend, g))
        };
        // `release`: without the interpreter lock (other threads run meanwhile). A small message
        // is applied holding it: taking the lock back costs a hand-over, up to the switch
        // interval when another thread is busy (measured: the convoy case of the feed benchmark).
        let out = if release { py.detach(work) } else { work() };
        let Some(out) = out else { return Ok(None) };
        // the notes: per token in the order of its first call, with its number of calls
        let mut order: Vec<Tok> = Vec::new();
        let mut count: FxHashMap<Tok, usize> = FxHashMap::default();
        for &t in &out.notes {
            let c = count.entry(t).or_insert(0);
            if *c == 0 {
                order.push(t);
            }
            *c += 1;
        }
        let notes = PyList::empty(py);
        for t in order {
            notes.append((self.name(py, t), count[&t]))?;
        }
        let resync = PyList::new(py, out.resync.iter().map(|&t| self.name(py, t)))?;
        let lag = PyList::new(py, out.lag_ts.iter())?;
        let usab = PyList::new(py, out.usab.iter().map(|&t| self.name(py, t)))?;
        let pops = PyList::empty(py);
        for (op, t, reason) in &out.pending_ops {
            pops.append((*op, self.name(py, *t), reason.as_deref()))?;
        }
        let logs = PyList::empty(py);
        for (t, r) in &out.logs {
            logs.append((self.name(py, *t), r.as_str()))?;
        }
        let fwd = PyList::empty(py);
        for (kind, key, raw) in &out.forwards {
            fwd.append((*kind, key.as_ref().map(|k| (k.0.as_str(), k.1.as_str(), k.2.as_str())), raw.as_deref()))?;
        }
        let counters = (out.dirty_marks, out.top_dirty, out.pending_set, out.pending_cleared, out.pending_snapshot,
                        out.deltas_without_snapshot, out.event_bytes);
        let items: Vec<Bound<'py, PyAny>> = vec![notes.into_any(), resync.into_any(), (lag, usab).into_pyobject(py)?.into_any(),
                                                 pops.into_any(),
                                                 counters.into_pyobject(py)?.into_any(), logs.into_any(),
                                                 (out.other_events, out.unknown).into_pyobject(py)?.into_any(),
                                                 fwd.into_any()];
        Ok(Some(PyTuple::new(py, items)?))
    }
}

/// Test helpers: Python's numbers as this core makes them.
#[pyfunction]
fn py_repr(x: f64) -> String {
    num::py_repr(x)
}

#[pyfunction]
fn round6(x: f64) -> f64 {
    num::round6(x)
}

#[pyfunction]
fn parse_float(s: &str) -> Option<f64> {
    num::parse_strict(s)
}

#[pymodule]
fn apab_core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", VERSION)?;
    m.add_class::<Core>()?;
    m.add_class::<crate::py_eval::GapEval>()?;
    m.add_function(wrap_pyfunction!(crate::py_eval::gap_eval_stats, m)?)?;
    m.add_function(wrap_pyfunction!(crate::py_eval::eval_ask_cost, m)?)?;
    m.add_function(wrap_pyfunction!(crate::py_eval::eval_best_bid, m)?)?;
    m.add_function(wrap_pyfunction!(crate::py_eval::eval_inconsistent, m)?)?;
    m.add_function(wrap_pyfunction!(crate::py_eval::eval_fee, m)?)?;
    m.add_function(wrap_pyfunction!(crate::py_eval::eval_partition, m)?)?;
    m.add_function(wrap_pyfunction!(crate::py_eval::eval_chain, m)?)?;
    #[cfg(unix)]
    m.add_class::<crate::py_net::Net>()?;
    m.add_function(wrap_pyfunction!(py_repr, m)?)?;
    m.add_function(wrap_pyfunction!(round6, m)?)?;
    m.add_function(wrap_pyfunction!(parse_float, m)?)?;
    let _ = PyKeyError::new_err("");
    Ok(())
}

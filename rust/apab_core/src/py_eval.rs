//! The Python binding of the evaluation's cost reading: `apab_core.GapEval`, one per
//! `apab.observe.gap.GapFunction` (its user; read `GapFunction._costs_view` and `unchanged`
//! there: this is that code, statement by statement, on the compiled store).
//!
//! What stays Python: each member's `m.tradeable` and `m.taker_delay_ms` (pure properties, read
//! by the caller for every member up front), `GapFunction._fees_of` (it rebuilds a member's fee
//! schedule when its fields change: the identity of the schedule is part of the memo's key, so it
//! is called exactly where the Python path calls it: up front in `costs`, as the Python loop does
//! for every member; from here in `unchanged`, whose loop stops early), the store's clock. What moved
//! here: the per-member memo (`_inc`), the book reads (versions, freshness, the top of each book
//! with its fee), the consistency test, the skip test's comparisons and the exact solvers of the
//! `partition` and `chain` shapes.
//!
//! The view's cache: every token the Python path puts into `view._cache` gets an entry here too,
//! in the same order: None where the book was not fresh, the snapshot object where the store has
//! already built it, else the `lazy` marker, which `FreshBooks` resolves with `store.get(token)`
//! when (if ever) someone reads it. The content is the same (the books do not change between
//! the evaluation and the reads of its view: both run in one synchronous stretch of the event
//! loop, and the only store call there, `mark_dirty`, drops the token from the view and changes
//! no level).
//!
//! The interpreter lock is held throughout (the call is short); the store's mutex is taken only
//! in Python-free stretches (no Python code runs while it is held), as in `py.rs`. No `unsafe`.

use std::sync::atomic::{AtomicU64, Ordering};

use pyo3::exceptions::{PyRecursionError, PyRuntimeError};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString, PyTuple};

use crate::eval::{self, Top, INF};
use crate::py::{lock, Core};
use crate::store::Tok;

static CALLS: AtomicU64 = AtomicU64::new(0);
static UNCHANGED: AtomicU64 = AtomicU64::new(0);
static READS: AtomicU64 = AtomicU64::new(0); // books read (the Python path's fresh_entry calls)
static LAZY: AtomicU64 = AtomicU64::new(0); // ... of them handed to the view as the lazy marker
static REUSED: AtomicU64 = AtomicU64::new(0); // members whose memo entry was reused
static SOLVED: AtomicU64 = AtomicU64::new(0); // partition / chain optimum computed here

/// `_inc[j]` without the snapshots (the view gets them from the store: same content).
struct Inc {
    fees: Py<PyAny>,
    vy: Option<u64>,
    vn: Option<u64>,
    y_alive: f64,
    n_alive: f64,
    cy: f64,
    sy: f64,
    cn: f64,
    sn: f64,
    bad: bool,
    ty: Option<u64>,
    tn: Option<u64>,
}

/// A member's fee parameters, read once per schedule object.
struct Fee {
    obj: Option<Py<PyAny>>,
    rate: f64,
    exponent: f64,
}

/// What the evaluation holds for a token: no fresh book, the store's current book of it (its
/// snapshot built or not), or a snapshot object found in the view (read as an object).
enum Val<'py> {
    No,
    Book,
    Obj(Bound<'py, PyAny>),
}

enum Shape {
    Other,
    Partition { exact: bool, k: usize },
    Chain { n_w: usize, intervals: Vec<(usize, usize, usize)> },
}

#[pyclass(module = "apab_core")]
pub struct GapEval {
    core: Py<Core>,
    names: Vec<Py<PyString>>,
    strs: Vec<String>,
    toks: Vec<Option<Tok>>,
    inc: Vec<Option<Inc>>,
    fee: Vec<Fee>,
    max_price: f64,
    tol: f64,
    lazy: Py<PyAny>,
    neumaier: bool,
    shape: Shape,
    /// build the snapshots for the view at once (a reader always follows: the quick filter of a
    /// partition) instead of handing out the lazy marker
    eager: bool,
}

fn recursion() -> PyErr {
    PyRecursionError::new_err("maximum recursion depth exceeded (mirror cycle)")
}

impl GapEval {
    fn tok(&mut self, core: &Core, i: usize) -> Option<Tok> {
        if self.toks[i].is_none() {
            self.toks[i] = lock(&core.st).find(&self.strs[i]); // (an interned token stays interned)
        }
        self.toks[i]
    }

    fn version(&mut self, core: &Core, i: usize, top: bool) -> Option<u64> {
        let t = self.tok(core, i)?;
        let st = lock(&core.st);
        let s = &st.slots[t as usize];
        if top { s.top_version } else { s.version }
    }

    fn fee_params(&mut self, j: usize, fees: &Bound<'_, PyAny>) -> PyResult<(f64, f64)> {
        let f = &mut self.fee[j];
        if let Some(o) = &f.obj {
            if o.bind(fees.py()).is(fees) {
                return Ok((f.rate, f.exponent));
            }
        }
        let rate: f64 = fees.getattr(intern!(fees.py(), "rate"))?.extract()?;
        let exponent: f64 = fees.getattr(intern!(fees.py(), "exponent"))?.extract()?;
        *f = Fee { obj: Some(fees.clone().unbind()), rate, exponent };
        Ok((rate, exponent))
    }

    /// `store.fresh_entry(token, max_age)` as the core answers it (one clock read when the
    /// token is known), without building the snapshot: (what the view gets, the sign of life).
    fn entry<'py>(&mut self, py: Python<'py>, core: &Core, i: usize, max_age: f64) -> PyResult<(Val<'py>, Bound<'py, PyAny>, f64)> {
        READS.fetch_add(1, Ordering::Relaxed);
        let Some(t) = self.tok(core, i) else { return Ok((Val::No, py.None().into_bound(py), f64::NEG_INFINITY)) };
        let now = core.now(py)?;
        let obj = {
            let mut st = lock(&core.st);
            let (src, _depth) = eval::source_depth(&st, t).map_err(|_| recursion())?;
            let Some(alive) = st.fresh_alive(src, max_age, now) else {
                return Ok((Val::No, py.None().into_bound(py), f64::NEG_INFINITY));
            };
            // building the snapshot lists its sides (Core.snapshot): what `_better_level` reads later
            if let Some(b) = st.slots[src as usize].book.as_mut() {
                b.bid_listed = true;
                b.ask_listed = true;
            }
            let c = lock(&core.cache);
            (Core::cached_get(py, &st, &c, t, 0), alive)
        };
        let (snap, alive) = obj;
        let shown = match snap {
            Some(s) => s,
            None => self.unbuilt(py, core, t)?,
        };
        Ok((Val::Book, shown, alive))
    }

    /// The view's entry for a fresh book whose snapshot is not built: built now (`eager`: the
    /// snapshot `get(t)` returns, as the Python path's `fresh_entry` builds it) or the marker.
    fn unbuilt<'py>(&self, py: Python<'py>, core: &Core, t: Tok) -> PyResult<Bound<'py, PyAny>> {
        if self.eager {
            if let Some(s) = core.get_depth(py, t, 0)? {
                return Ok(s);
            }
        }
        LAZY.fetch_add(1, Ordering::Relaxed);
        Ok(self.lazy.bind(py).clone())
    }

    /// What the view gets for a token whose book is the store's current one (the memo's reuse).
    fn shown<'py>(&self, py: Python<'py>, core: &Core, t: Option<Tok>) -> PyResult<Bound<'py, PyAny>> {
        let Some(t) = t else { return self.unbuilt_none(py) };
        let cached = {
            let st = lock(&core.st);
            let c = lock(&core.cache);
            Core::cached_get(py, &st, &c, t, 0)
        };
        match cached {
            Some(s) => Ok(s),
            None => self.unbuilt(py, core, t),
        }
    }

    fn unbuilt_none<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        LAZY.fetch_add(1, Ordering::Relaxed);
        Ok(self.lazy.bind(py).clone())
    }

    /// `_top(token, book, fees, max_price)`.
    fn top(&mut self, core: &Core, i: usize, val: &Val<'_>, rate: f64, exponent: f64) -> PyResult<Top> {
        match val {
            Val::No => unreachable!("no book"),
            Val::Book => {
                let t = self.tok(core, i).ok_or_else(|| PyRuntimeError::new_err("lazy book of an unknown token"))?;
                let st = lock(&core.st);
                let (src, depth) = eval::source_depth(&st, t).map_err(|_| recursion())?;
                match st.book(src) {
                    Some(b) if b.has_snapshot => Ok(eval::top_of_book(b, depth, rate, exponent, self.max_price)),
                    _ => Err(PyRuntimeError::new_err("the book of a lazy view entry is gone")),
                }
            }
            Val::Obj(o) => {
                let levels = |side: &str| -> PyResult<Vec<(f64, f64)>> {
                    let mut out = Vec::new();
                    for lv in o.getattr(side)?.try_iter()? {
                        let lv = lv?;
                        out.push((lv.getattr(intern!(o.py(), "price"))?.extract()?, lv.getattr(intern!(o.py(), "size"))?.extract()?));
                    }
                    Ok(out)
                };
                let asks = levels("asks")?;
                let bids = levels("bids")?;
                let (raw, eff, size) = eval::ask_cost(asks.into_iter(), rate, exponent, self.max_price);
                Ok((raw, eff, size, eval::best_bid(bids.into_iter())))
            }
        }
    }

    /// What the view holds for a token already in it (`cache[t]`): the marker stands for the
    /// store's current book.
    fn view_val<'py>(&self, v: Bound<'py, PyAny>) -> Val<'py> {
        if v.is_none() {
            Val::No
        } else if v.is(self.lazy.bind(v.py())) {
            Val::Book
        } else {
            Val::Obj(v)
        }
    }
}

#[pymethods]
impl GapEval {
    /// `tokens`: `GapFunction._tokens` (token per index 2j / 2j+1); `max_price` and `tol`
    /// (`ladders.MIRROR_TOL`) as the Python path reads them; `lazy` the view's marker;
    /// `neumaier`: this interpreter's float `sum()` compensates (3.12 and later).
    #[new]
    fn new(core: Py<Core>, tokens: Vec<Bound<'_, PyString>>, max_price: f64, tol: f64, lazy: Py<PyAny>, neumaier: bool) -> PyResult<Self> {
        let n = tokens.len();
        let strs: Vec<String> = tokens.iter().map(|s| s.to_str().map(str::to_owned)).collect::<PyResult<_>>()?;
        Ok(GapEval {
            core,
            names: tokens.into_iter().map(|s| s.unbind()).collect(),
            strs,
            toks: vec![None; n],
            inc: (0..n / 2).map(|_| None).collect(),
            fee: (0..n / 2).map(|_| Fee { obj: None, rate: 0.0, exponent: 1.0 }).collect(),
            max_price,
            tol,
            lazy,
            neumaier,
            shape: Shape::Other,
            eager: false,
        })
    }

    /// The exact solver this relationship's shape allows here (`partition`: `exact`, `k` the
    /// number of members; `chain`: `n_w` worlds and the token intervals), or none.
    #[pyo3(signature = (kind, exact=false, k=0, n_w=0, intervals=Vec::new(), eager=false))]
    fn set_shape(&mut self, kind: &str, exact: bool, k: usize, n_w: usize, intervals: Vec<(usize, usize, usize)>, eager: bool) {
        self.eager = eager;
        self.shape = match kind {
            "partition" => Shape::Partition { exact, k },
            "chain" => Shape::Chain { n_w, intervals },
            _ => Shape::Other,
        };
    }

    /// `_inc.clear()` (the store's epoch changed).
    fn clear(&mut self) {
        for c in self.inc.iter_mut() {
            *c = None;
        }
    }

    /// `_costs_view` on the view whose cache is `cache`: `js` the members of `GapFunction._pairs`,
    /// `fees` per pair what the Python path decides for it first (None: skipped now, not
    /// tradeable or delayed or without a usable fee schedule; else its `_fees_of`): (costs, sizes,
    /// complete, inconsistent, active, solved), the last None or (c*, [(token index, shares)]) for
    /// the partition and chain shapes.
    fn costs<'py>(&mut self, py: Python<'py>, cache: &Bound<'py, PyDict>, js: Vec<usize>, fees: &Bound<'py, PyList>,
                  max_age: f64) -> PyResult<Bound<'py, PyTuple>> {
        CALLS.fetch_add(1, Ordering::Relaxed);
        let core_obj = self.core.clone_ref(py);
        let core = core_obj.get();
        let now = core.now(py)?; // store.now()
        let n = self.names.len();
        let mut costs = vec![INF; n];
        let mut sizes = vec![0.0f64; n];
        let mut complete = true;
        let mut inconsistent = false;
        let mut active: Option<Vec<usize>> = Some(Vec::new());
        for (k, fees) in fees.iter().enumerate() {
            let j = js[k];
            if fees.is_none() {
                continue; // exactly the markets build_token_inputs skips at this moment
            }
            let (rate, exponent) = self.fee_params(j, &fees)?;
            if let Some(a) = active.as_mut() {
                a.push(j);
            }
            let (yi, ni) = (2 * j, 2 * j + 1);
            let yname = self.names[yi].bind(py).clone();
            let nname = self.names[ni].bind(py).clone();
            let reuse = match &self.inc[j] {
                None => None,
                Some(c) => {
                    let (fy, fn_, ay, an) = (c.vy, c.vn, c.y_alive, c.n_alive);
                    let same_fees = c.fees.bind(py).is(&fees);
                    Some((same_fees, fy, fn_, ay, an))
                }
            };
            if let Some((same_fees, fy, fn_, ay, an)) = reuse {
                if same_fees && self.version(core, yi, false) == fy && self.version(core, ni, false) == fn_
                    && (now - ay) * 1000.0 <= max_age && (now - an) * 1000.0 <= max_age
                    && !cache.contains(&yname)? && !cache.contains(&nname)? {
                    let ty = self.tok(core, yi);
                    let tn = self.tok(core, ni);
                    let sy = self.shown(py, core, ty)?;
                    let sn = self.shown(py, core, tn)?;
                    cache.set_item(&yname, sy)?;
                    cache.set_item(&nname, sn)?;
                    let c = self.inc[j].as_ref().expect("reused");
                    costs[yi] = c.cy;
                    sizes[yi] = c.sy;
                    costs[ni] = c.cn;
                    sizes[ni] = c.sn;
                    if c.bad {
                        inconsistent = true;
                    }
                    REUSED.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            }
            let vy = self.version(core, yi, false);
            let vn = self.version(core, ni, false);
            let (yes, y_alive) = match cache.get_item(&yname)? {
                Some(v) => (self.view_val(v), None),
                None => {
                    let (val, shown, alive) = self.entry(py, core, yi, max_age)?;
                    cache.set_item(&yname, shown)?;
                    (val, Some(alive))
                }
            };
            let (no, n_alive) = match cache.get_item(&nname)? {
                Some(v) => (self.view_val(v), None),
                None => {
                    let (val, shown, alive) = self.entry(py, core, ni, max_age)?;
                    cache.set_item(&nname, shown)?;
                    (val, Some(alive))
                }
            };
            let (mut ya, mut na) = (INF, INF);
            let (mut yb, mut nb) = (None, None);
            let y_has = !matches!(yes, Val::No);
            let n_has = !matches!(no, Val::No);
            if !y_has {
                complete = false;
            } else {
                let (raw, eff, size, best) = self.top(core, yi, &yes, rate, exponent)?;
                ya = raw;
                costs[yi] = eff;
                sizes[yi] = size;
                yb = best;
            }
            if !n_has {
                complete = false;
            } else {
                let (raw, eff, size, best) = self.top(core, ni, &no, rate, exponent)?;
                na = raw;
                costs[ni] = eff;
                sizes[ni] = size;
                nb = best;
            }
            let bad = eval::inconsistent(ya, yb, na, nb, y_has && n_has, self.tol);
            if bad {
                inconsistent = true;
            }
            match (y_has && n_has, y_alive, n_alive) {
                (true, Some(y_alive), Some(n_alive)) => {
                    let ty = self.version(core, yi, true);
                    let tn = self.version(core, ni, true);
                    self.inc[j] = Some(Inc {
                        fees: fees.unbind(), vy, vn, y_alive, n_alive, cy: costs[yi], sy: sizes[yi], cn: costs[ni],
                        sn: sizes[ni], bad, ty, tn,
                    });
                }
                _ => {
                    self.inc[j] = None;
                    active = None;
                }
            }
        }
        let solved = match &self.shape {
            Shape::Other => None,
            Shape::Partition { exact, k } => Some(eval::solve_partition(&costs, *k, *exact, self.neumaier)),
            Shape::Chain { n_w, intervals } => Some(eval::solve_chain(&costs, *n_w, intervals)),
        };
        let solved_py: Bound<'py, PyAny> = match solved {
            None => py.None().into_bound(py),
            Some((v, basket)) => {
                SOLVED.fetch_add(1, Ordering::Relaxed);
                (v, PyList::new(py, basket)?).into_pyobject(py)?.into_any()
            }
        };
        let active_py: Bound<'py, PyAny> = match active {
            None => py.None().into_bound(py),
            Some(a) => PyTuple::new(py, a)?.into_any(),
        };
        let items: Vec<Bound<'py, PyAny>> = vec![PyList::new(py, costs)?.into_any(), PyList::new(py, sizes)?.into_any(),
                                                 complete.into_pyobject(py)?.to_owned().into_any(),
                                                 inconsistent.into_pyobject(py)?.to_owned().into_any(), active_py, solved_py];
        PyTuple::new(py, items)
    }

    /// `unchanged`'s loop after its first checks (`active` not None, the same epoch, `now` read):
    /// `pairs` (`GapFunction._pairs`), `skips` per pair whether its market is skipped now (not
    /// tradeable or delayed: pure properties, read for every pair up front), `fees_of` (called
    /// exactly where the Python loop calls it), `fee_rows` (`GapFunction._fees`).
    fn unchanged(&mut self, py: Python<'_>, pairs: &Bound<'_, PyList>, skips: Vec<bool>, fees_of: &Bound<'_, PyAny>,
                 fee_rows: &Bound<'_, PyList>, active: Vec<usize>, now: f64, max_age: f64) -> PyResult<bool> {
        UNCHANGED.fetch_add(1, Ordering::Relaxed);
        let core_obj = self.core.clone_ref(py);
        let core = core_obj.get();
        let n = active.len();
        let mut k = 0usize;
        for (p, pair) in pairs.iter().enumerate() {
            let pair = pair.cast_into::<PyTuple>()?;
            let jo = pair.get_item(0)?;
            let j: usize = jo.extract()?;
            let m = pair.get_item(1)?;
            let read = k < n && active[k] == j;
            if skips[p] {
                if read {
                    return Ok(false);
                }
                continue;
            }
            let fees = fees_of.call1((m, jo))?;
            if fees.is_none() {
                if read {
                    return Ok(false);
                }
                continue;
            }
            if !read || !fee_rows.get_item(j)?.get_item(2)?.is_truthy()? {
                return Ok(false);
            }
            k += 1;
            let (same, ty0, tn0, ay, an) = match &self.inc[j] {
                None => return Ok(false),
                Some(c) => (c.fees.bind(py).is(&fees), c.ty, c.tn, c.y_alive, c.n_alive),
            };
            if !same || self.version(core, 2 * j, true) != ty0 || self.version(core, 2 * j + 1, true) != tn0
                || (now - ay) * 1000.0 > max_age || (now - an) * 1000.0 > max_age {
                return Ok(false);
            }
        }
        Ok(k == n)
    }
}

/// The counters of every GapEval of this process: (calls, unchanged calls, books read, of them
/// handed to the view lazily, members whose memo entry was reused, optima solved here).
#[pyfunction]
pub fn gap_eval_stats() -> (u64, u64, u64, u64, u64, u64) {
    (CALLS.load(Ordering::Relaxed), UNCHANGED.load(Ordering::Relaxed), READS.load(Ordering::Relaxed),
     LAZY.load(Ordering::Relaxed), REUSED.load(Ordering::Relaxed), SOLVED.load(Ordering::Relaxed))
}

// ------------------------------------------------------------------ test helpers (the arithmetic alone)

/// `gap._ask_cost` on (price, size) pairs.
#[pyfunction]
pub fn eval_ask_cost(levels: Vec<(f64, f64)>, rate: f64, exponent: f64, max_price: f64) -> (f64, f64, f64) {
    eval::ask_cost(levels.into_iter(), rate, exponent, max_price)
}

/// `quickfilter._best_bid` on (price, size) pairs.
#[pyfunction]
pub fn eval_best_bid(levels: Vec<(f64, f64)>) -> Option<f64> {
    eval::best_bid(levels.into_iter())
}

/// `quickfilter._inconsistent`.
#[pyfunction]
pub fn eval_inconsistent(yes_ask: f64, yes_bid: Option<f64>, no_ask: f64, no_bid: Option<f64>, both: bool, tol: f64) -> bool {
    eval::inconsistent(yes_ask, yes_bid, no_ask, no_bid, both, tol)
}

/// `FeeSchedule(rate, exponent).taker_fee_per_share(price)` for a finite price.
#[pyfunction]
pub fn eval_fee(rate: f64, exponent: f64, price: f64) -> f64 {
    eval::fee_per_share(rate, exponent, price)
}

/// `GapFunction._solve_partition` (`k` members).
#[pyfunction]
pub fn eval_partition(costs: Vec<f64>, k: usize, exact: bool, neumaier: bool) -> (f64, Vec<(usize, f64)>) {
    eval::solve_partition(&costs, k, exact, neumaier)
}

/// `GapFunction._solve_chain`.
#[pyfunction]
pub fn eval_chain(costs: Vec<f64>, n_w: usize, intervals: Vec<(usize, usize, usize)>) -> (f64, Vec<(usize, f64)>) {
    eval::solve_chain(&costs, n_w, &intervals)
}

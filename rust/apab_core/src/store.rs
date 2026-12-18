//! The order-book store with exactly the semantics of `apab.polymarket.books.OrderBookStore`
//! (read that file: every rule here is a line of it). Pure Rust: no Python object lives here, so
//! the frame path can run with the interpreter lock released. Tokens are interned to integers;
//! levels are sorted vectors of (price, size); feed groups are integers (the Python side maps
//! its group objects to them).
//!
//! What Python keeps outside (see `books_core.py`): the listeners (this store returns whom to
//! notify, in order), the log lines (returned too), the last trades, and the Python objects a
//! read builds (cached by the binding, invalidated through the generation numbers kept here).

use rustc_hash::{FxHashMap, FxHashSet};

use crate::num::round6;

pub type Tok = u32;
pub type Gid = u32;

pub const DEFAULT_USABLE_SILENCE_MS: f64 = 3000.0;
pub const DEFAULT_LOAD_TAU_S: f64 = 60.0;

#[derive(Clone, Debug, Default)]
pub struct Book {
    /// best first (price descending); prices are unique (rounded to 6 decimals)
    pub bids: Vec<(f64, f64)>,
    /// best first (price ascending)
    pub asks: Vec<(f64, f64)>,
    /// Python's `bid_list is not None`: the side was read since the last snapshot (decides which
    /// of `_better_level`'s two branches runs)
    pub bid_listed: bool,
    pub ask_listed: bool,
    pub exchange_ts_ms: Option<i64>,
    pub changed_mono: Option<f64>,
    pub snapshot_mono: Option<f64>,
    pub validated_mono: f64,
    pub tick_size: Option<f64>,
    pub min_order_size: Option<f64>,
    pub book_hash: Option<String>,
    pub has_snapshot: bool,
    pub dirty: Option<String>,
    pub awaiting_feed_snapshot: bool,
    pub pending: Option<String>,
    /// `snap = None` in Python bumps this (the binding's cached snapshot is stale)
    pub snap_gen: u64,
    /// `bid_levels = None` / `ask_levels = None` in Python bump these
    pub bid_gen: u64,
    pub ask_gen: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Acc {
    pub m: i64,
    pub e: i64,
    pub b: f64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct LoadRec {
    pub r: [f64; 3],
    pub at: f64,
    pub tm: i64,
    pub te: i64,
    pub tb: f64,
}

#[derive(Clone, Debug, Default)]
pub struct Slot {
    pub name: String,
    pub book: Option<Book>,
    pub feed_alive: Option<f64>,
    pub group: Option<(Gid, u64)>,
    pub acc: Option<Acc>,
    pub load: Option<LoadRec>,
    pub version: Option<u64>,
    pub top_version: Option<u64>,
    pub mirror_src: Option<Tok>,
}

#[derive(Clone, Debug, Default)]
pub struct Group {
    pub members: Option<FxHashSet<Tok>>, // None: not in `_group_members`
    pub lag: Option<f64>,
    pub lagging: bool,
    /// `_group_up`: None = absent, Some(None) = down, Some(Some(t)) = up since t
    pub up: Option<Option<f64>>,
    pub alive: Option<(f64, u64)>,
    pub alive_reported: Option<bool>,
}

/// One notification (a listener call) of a token; derived tokens follow their source.
pub type Notes = Vec<Tok>;

#[derive(Default)]
pub struct State {
    pub slots: Vec<Slot>,
    pub ids: FxHashMap<String, Tok>,
    pub groups: Vec<Group>,
    pub usable_silence_ms: f64,
    pub load_tau_s: f64,
    pub ts_backwards: i64,
    pub epoch: i64,
    pub version: u64,
    pub seq: u64,
    pub usab: Vec<Tok>,
    pub has_mirrors: bool,
    pub mirrors: Vec<(Tok, Tok)>,          // derived -> source, in insertion order
    pub mirrors_of: FxHashMap<Tok, Vec<Tok>>, // source -> derived
    pub acc_n: usize,                      // tokens with a pending load count
    /// generation numbers of the books' read caches: unique over the store's life (a book
    /// dropped and made again never reuses one, so a cache can never match a stale entry)
    pub gen: u64,
    pub book_n: usize,
}

fn better_level(levels: &[(f64, f64)], listed: bool, price: f64, bids: bool, in_dict_order: &[(f64, f64)]) -> bool {
    // books._better_level: Some(p) is "true"
    if listed {
        for &(p, _) in levels {
            if if bids { p <= price } else { p >= price } {
                return false;
            }
            if 0.0 < p && p < 1.0 {
                return true;
            }
        }
        return false;
    }
    // the dict branch: any key strictly better and valid by its own rule (order does not matter)
    if bids {
        in_dict_order.iter().any(|&(p, _)| price < p && p < 1.0)
    } else {
        in_dict_order.iter().any(|&(p, _)| 0.0 < p && p < price)
    }
}

impl State {
    pub fn new() -> Self {
        State {
            usable_silence_ms: DEFAULT_USABLE_SILENCE_MS,
            load_tau_s: DEFAULT_LOAD_TAU_S,
            ..Default::default()
        }
    }

    // ------------------------------------------------------------------ interning
    pub fn tok(&mut self, name: &str) -> Tok {
        if let Some(&t) = self.ids.get(name) {
            return t;
        }
        let t = self.slots.len() as Tok;
        self.slots.push(Slot { name: name.to_string(), ..Default::default() });
        self.ids.insert(name.to_string(), t);
        t
    }

    pub fn find(&self, name: &str) -> Option<Tok> {
        self.ids.get(name).copied()
    }

    pub fn group(&mut self, g: Gid) -> &mut Group {
        let i = g as usize;
        if i >= self.groups.len() {
            self.groups.resize_with(i + 1, Group::default);
        }
        &mut self.groups[i]
    }

    fn group_ref(&self, g: Gid) -> Option<&Group> {
        self.groups.get(g as usize)
    }

    fn src(&self, t: Tok) -> Tok {
        if self.has_mirrors {
            self.slots[t as usize].mirror_src.unwrap_or(t)
        } else {
            t
        }
    }

    pub fn is_derived(&self, t: Tok) -> bool {
        self.has_mirrors && self.slots[t as usize].mirror_src.is_some()
    }

    pub fn source_of(&self, t: Tok) -> Option<Tok> {
        if self.has_mirrors {
            self.slots[t as usize].mirror_src
        } else {
            None
        }
    }

    /// `_usab.add(t)`: logged in order; the Python side replays the log into its own set (the
    /// iteration order of a Python set depends on the order of its additions, and what the
    /// coverage tracker writes follows that order).
    fn add_usab(&mut self, t: Tok) {
        self.usab.push(t);
    }

    fn book_mut(&mut self, t: Tok) -> &mut Book {
        let s = &mut self.slots[t as usize];
        if s.book.is_none() {
            self.gen += 3;
            let g = self.gen;
            s.book = Some(Book { snap_gen: g, bid_gen: g - 1, ask_gen: g - 2, ..Book::default() });
            self.book_n += 1;
        }
        s.book.as_mut().unwrap()
    }

    pub fn book(&self, t: Tok) -> Option<&Book> {
        self.slots.get(t as usize).and_then(|s| s.book.as_ref())
    }

    // ------------------------------------------------------------------ change tracking
    fn bump(&mut self, t: Tok, top: bool) {
        self.version += 1;
        let v = self.version;
        let s = &mut self.slots[t as usize];
        s.version = Some(v);
        if top {
            s.top_version = Some(v);
        }
        if self.has_mirrors {
            if let Some(ds) = self.mirrors_of.get(&t) {
                for &d in ds.iter() {
                    let sd = &mut self.slots[d as usize];
                    sd.version = Some(v);
                    if top {
                        sd.top_version = Some(v);
                    }
                }
            }
        }
    }

    /// `_notify(t)`: the token, then its derived tokens.
    fn notify(&self, t: Tok, notes: &mut Notes) {
        notes.push(t);
        if self.has_mirrors {
            if let Some(ds) = self.mirrors_of.get(&t) {
                notes.extend(ds.iter().copied());
            }
        }
    }

    // ------------------------------------------------------------------ updates
    /// Levels as `(price, size)` already floats. Returns nothing; notes the listeners' calls.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_snapshot(&mut self, t: Tok, bids: &[(f64, f64)], asks: &[(f64, f64)], exchange_ts_ms: Option<i64>,
                          tick_size: Option<f64>, min_order_size: Option<f64>, book_hash: Option<String>,
                          mark_alive: bool, now: f64, notes: &mut Notes) {
        if self.is_derived(t) {
            return;
        }
        let needs_usab = match self.book(t) {
            None => true,
            Some(b) => !b.has_snapshot || b.dirty.is_some() || b.awaiting_feed_snapshot || b.pending.is_some(),
        };
        if needs_usab {
            self.add_usab(t);
        }
        let side = |levels: &[(f64, f64)], desc: bool| -> Vec<(f64, f64)> {
            let mut v: Vec<(f64, f64)> = Vec::with_capacity(levels.len());
            for &(p, s) in levels {
                if !(p.is_finite() && s.is_finite()) || s <= 0.0 || p <= 0.0 || p >= 1.0 {
                    continue;
                }
                v.push((round6(p), s));
            }
            // stable: equal prices keep their input order, so the sums below add in that order
            if desc {
                v.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap());
            } else {
                v.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
            }
            let mut out: Vec<(f64, f64)> = Vec::with_capacity(v.len());
            for (p, s) in v {
                match out.last_mut() {
                    Some(last) if last.0 == p => last.1 += s,
                    _ => out.push((p, 0.0 + s)),
                }
            }
            out
        };
        let nb = side(bids, true);
        let na = side(asks, false);
        let ts_back;
        self.gen += 3;
        let g = self.gen;
        {
            let b = self.book_mut(t);
            b.bids = nb;
            b.asks = na;
            b.bid_listed = false;
            b.ask_listed = false;
            b.snap_gen = g;
            b.bid_gen = g - 1;
            b.ask_gen = g - 2;
            let old = b.exchange_ts_ms;
            ts_back = matches!((old, exchange_ts_ms), (Some(o), Some(n)) if n < o);
            if !ts_back {
                b.exchange_ts_ms = if exchange_ts_ms.is_some() { exchange_ts_ms } else { old };
            }
            b.validated_mono = now;
            b.snapshot_mono = Some(now);
            b.changed_mono = Some(now);
            if let Some(x) = tick_size {
                b.tick_size = Some(x);
            }
            if let Some(x) = min_order_size {
                b.min_order_size = Some(x);
            }
            b.book_hash = book_hash;
            b.has_snapshot = true;
            b.pending = None;
            if mark_alive {
                b.awaiting_feed_snapshot = false;
            }
            if !b.awaiting_feed_snapshot {
                b.dirty = None;
            }
        }
        if ts_back {
            self.ts_backwards += 1;
        }
        if mark_alive {
            self.slots[t as usize].feed_alive = Some(now);
        }
        self.bump(t, true);
        self.notify(t, notes);
    }

    /// Returns Err(reason) when Python's apply_level would mark the book dirty for a bad level
    /// (done here too), Ok otherwise. `buy`: Side.BUY.
    pub fn apply_level(&mut self, t: Tok, buy: bool, p: f64, s: f64, exchange_ts_ms: Option<i64>, now: f64,
                       notes: &mut Notes, logs: &mut Vec<(Tok, String)>) -> Result<(), ()> {
        let ok = matches!(self.book(t), Some(b) if b.has_snapshot);
        if !ok {
            if self.is_derived(t) {
                return Ok(());
            }
            self.mark_dirty(t, "delta before snapshot".to_string(), notes, logs);
            return Ok(());
        }
        if !(p.is_finite() && s.is_finite()) || s < 0.0 {
            return Err(()); // (the caller formats Python's reason: it has the raw values)
        }
        let k = round6(p);
        let top;
        self.gen += 2;
        let g = self.gen;
        {
            let b = self.slots[t as usize].book.as_mut().unwrap();
            let (levels, listed) = if buy {
                b.bid_gen = g - 1;
                (&mut b.bids, b.bid_listed)
            } else {
                b.ask_gen = g - 1;
                (&mut b.asks, b.ask_listed)
            };
            // find k in the sorted side
            let pos = if buy {
                levels.binary_search_by(|lv| k.partial_cmp(&lv.0).unwrap())
            } else {
                levels.binary_search_by(|lv| lv.0.partial_cmp(&k).unwrap())
            };
            match pos {
                Ok(i) => {
                    if s == 0.0 {
                        levels.remove(i);
                    } else {
                        levels[i].1 = s;
                    }
                }
                Err(i) => {
                    if s != 0.0 {
                        levels.insert(i, (k, s));
                    }
                }
            }
            top = !better_level(levels, listed, k, buy, levels);
            b.snap_gen = g;
            if let Some(ts) = exchange_ts_ms {
                match b.exchange_ts_ms {
                    Some(old) if ts < old => {
                        self.ts_backwards += 1;
                    }
                    _ => b.exchange_ts_ms = Some(ts),
                }
            }
            b.validated_mono = now;
            b.changed_mono = Some(now);
        }
        self.slots[t as usize].feed_alive = Some(now);
        self.bump(t, top);
        self.notify(t, notes);
        Ok(())
    }

    pub fn set_tick_size(&mut self, t: Tok, tick: f64, notes: &mut Notes) {
        self.gen += 1;
        let g = self.gen;
        let Some(b) = self.slots[t as usize].book.as_mut() else { return };
        b.tick_size = Some(tick);
        b.snap_gen = g;
        self.bump(t, true);
        self.notify(t, notes);
    }

    pub fn mark_dirty(&mut self, t: Tok, reason: String, notes: &mut Notes, logs: &mut Vec<(Tok, String)>) {
        let t = self.src(t);
        self.add_usab(t);
        let b = self.book_mut(t);
        if b.dirty.is_none() {
            logs.push((t, reason.clone()));
        }
        b.dirty = Some(reason);
        b.pending = None;
        self.bump(t, true);
        self.notify(t, notes);
    }

    pub fn mark_pending(&mut self, t: Tok, reason: String) -> bool {
        let Some(b) = self.slots[t as usize].book.as_mut() else { return false };
        if !b.has_snapshot || b.dirty.is_some() || b.awaiting_feed_snapshot {
            return false;
        }
        let newly = b.pending.is_none();
        b.pending = Some(reason);
        if newly {
            self.add_usab(t);
            self.bump(t, true);
        }
        newly
    }

    pub fn clear_pending(&mut self, t: Tok, notes: &mut Notes) -> bool {
        let Some(b) = self.slots[t as usize].book.as_mut() else { return false };
        if b.pending.is_none() {
            return false;
        }
        b.pending = None;
        self.add_usab(t);
        self.bump(t, true);
        self.notify(t, notes);
        true
    }

    pub fn is_pending(&self, t: Tok) -> bool {
        matches!(self.book(t), Some(b) if b.pending.is_some())
    }

    pub fn mark_feed_alive(&mut self, ts: &[Tok], now: f64) {
        for &t in ts {
            self.slots[t as usize].feed_alive = Some(now);
        }
    }

    fn group_sign(&self, t: Tok) -> Option<f64> {
        let (g, seq) = self.slots[t as usize].group?;
        let grp = self.group_ref(g)?;
        match grp.alive {
            Some((at, s)) if s > seq => Some(at),
            _ => None,
        }
    }

    pub fn join_feed_group(&mut self, ts: &[Tok], g: Gid) {
        self.seq += 1;
        let joined = (g, self.seq);
        {
            let grp = self.group(g);
            if grp.members.is_none() {
                grp.members = Some(FxHashSet::default());
            }
        }
        for &t in ts {
            if let Some(alive) = self.group_sign(t) {
                let cur = self.slots[t as usize].feed_alive.unwrap_or(f64::NEG_INFINITY);
                if alive > cur {
                    self.slots[t as usize].feed_alive = Some(alive);
                }
            }
            if let Some((og, _)) = self.slots[t as usize].group {
                if og != g {
                    if let Some(m) = self.groups.get_mut(og as usize).and_then(|x| x.members.as_mut()) {
                        m.remove(&t);
                    }
                }
            }
            self.slots[t as usize].group = Some(joined);
            self.groups[g as usize].members.as_mut().unwrap().insert(t); // (_usab: the Python side)
        }
        self.epoch += 1;
    }

    pub fn mark_group_alive(&mut self, g: Gid, now: f64) {
        self.seq += 1;
        let seq = self.seq;
        self.group(g).alive = Some((now, seq));
    }

    pub fn forget_feed_group(&mut self, g: Gid) {
        let members = {
            let grp = self.group(g);
            grp.alive = None;
            grp.lag = None;
            grp.lagging = false;
            grp.up = None;
            grp.alive_reported = None;
            grp.members.take()
        };
        drop(members); // (_usab.update(members): the Python side, with its own member sets)
        self.epoch += 1;
    }

    pub fn mark_validated(&mut self, ts: &[Tok], now: f64) {
        for &t in ts {
            let t = self.src(t);
            let ok = matches!(self.book(t), Some(b) if b.has_snapshot);
            if ok {
                self.gen += 1;
                let g = self.gen;
                let b = self.slots[t as usize].book.as_mut().unwrap();
                b.validated_mono = now;
                b.snap_gen = g;
                self.bump(t, true);
            }
        }
    }

    /// Returns the tokens newly marked dirty (for the one log line).
    pub fn mark_feed_down(&mut self, ts: &[Tok], notes: &mut Notes) -> Vec<Tok> {
        let mut newly = Vec::new();
        for &t in ts {
            self.slots[t as usize].feed_alive = None;
            if let Some((g, _)) = self.slots[t as usize].group {
                self.seq += 1;
                self.slots[t as usize].group = Some((g, self.seq));
            }
            self.add_usab(t);
            let b = self.book_mut(t);
            b.awaiting_feed_snapshot = true;
            b.pending = None;
            if b.dirty.is_none() {
                newly.push(t);
            }
            b.dirty = Some("feed disconnected".to_string());
            self.bump(t, true);
            self.notify(t, notes);
        }
        newly
    }

    pub fn forget(&mut self, ts: &[Tok]) {
        for &t in ts {
            let s = &mut self.slots[t as usize];
            if s.book.take().is_some() {
                self.book_n -= 1;
            }
            s.feed_alive = None;
            let joined = s.group.take();
            s.load = None;
            if s.acc.take().is_some() {
                self.acc_n -= 1;
            }
            s.version = None;
            s.top_version = None;
            if let Some((g, _)) = joined {
                if let Some(m) = self.groups.get_mut(g as usize).and_then(|x| x.members.as_mut()) {
                    m.remove(&t);
                }
            }
            // (_usab.add: the Python side)
        }
        self.epoch += 1;
    }

    // ------------------------------------------------------------------ reads
    pub fn has_snapshot(&self, t: Tok) -> bool {
        let t = self.src(t);
        matches!(self.book(t), Some(b) if b.has_snapshot)
    }

    /// (best bid, best ask) of a source token's book; None without a snapshot.
    pub fn top_src(&self, t: Tok) -> Option<(Option<f64>, Option<f64>)> {
        let b = self.book(t)?;
        if !b.has_snapshot {
            return None;
        }
        Some((b.bids.first().map(|x| x.0), b.asks.first().map(|x| x.0)))
    }

    /// `top` (a derived token: its source's, flipped; Python recurses along a chain of
    /// mirrors: so does this, and a cycle is an error as Python's RecursionError is).
    pub fn top(&self, t: Tok) -> Result<Option<(Option<f64>, Option<f64>)>, ()> {
        self.top_depth(t, 0)
    }

    fn top_depth(&self, t: Tok, depth: usize) -> Result<Option<(Option<f64>, Option<f64>)>, ()> {
        if let Some(src) = self.source_of(t) {
            if depth > 900 {
                return Err(());
            }
            let Some((bid, ask)) = self.top_depth(src, depth + 1)? else { return Ok(None) };
            return Ok(Some((ask.map(crate::num::flip), bid.map(crate::num::flip))));
        }
        Ok(self.top_src(t))
    }

    /// `_fresh_alive` of a source token: the sign of life it is judged fresh by.
    pub fn fresh_alive(&self, t: Tok, max_silence_ms: f64, now: f64) -> Option<f64> {
        let s = self.slots.get(t as usize)?;
        let b = s.book.as_ref()?;
        if !b.has_snapshot || b.dirty.is_some() || b.awaiting_feed_snapshot || b.pending.is_some() {
            return None;
        }
        let mut alive = s.feed_alive;
        if let Some((g, seq)) = s.group {
            let grp = self.group_ref(g);
            if let Some(grp) = grp {
                if grp.lagging {
                    return None;
                }
                if let Some((at, gs)) = grp.alive {
                    if gs > seq && alive.is_none_or(|a| at > a) {
                        alive = Some(at);
                    }
                }
            }
        }
        let alive = alive?;
        let x = (now - alive) * 1000.0;
        let silence = if x > 0.0 { x } else { 0.0 };
        if silence > max_silence_ms {
            return None;
        }
        Some(alive)
    }

    pub fn silence_ms(&self, t: Tok, now: f64) -> Option<f64> {
        let t = self.src(t);
        let mut alive = self.slots[t as usize].feed_alive;
        if self.slots[t as usize].group.is_some() {
            if let Some(sign) = self.group_sign(t) {
                if alive.is_none_or(|a| sign > a) {
                    alive = Some(sign);
                }
            }
        }
        let alive = alive?;
        let x = (now - alive) * 1000.0;
        Some(if x > 0.0 { x } else { 0.0 })
    }

    pub fn update_age_ms(&self, t: Tok, now: f64) -> Option<f64> {
        let t = self.src(t);
        let b = self.book(t)?;
        if !b.has_snapshot {
            return None;
        }
        let x = (now - b.validated_mono) * 1000.0;
        Some(if x > 0.0 { x } else { 0.0 })
    }

    pub fn is_dirty(&self, t: Tok) -> bool {
        let t = self.src(t);
        match self.book(t) {
            None => true,
            Some(b) => !b.has_snapshot || b.dirty.is_some() || b.awaiting_feed_snapshot || b.pending.is_some(),
        }
    }

    /// `_state` of a source token; None when the store knows nothing of it.
    pub fn state(&self, t: Tok, now: f64) -> Option<&'static str> {
        let s = &self.slots[t as usize];
        let b = s.book.as_ref();
        let group = s.group.map(|x| x.0);
        let gup = group.and_then(|g| self.group_ref(g)).and_then(|g| g.up);
        let down = matches!(gup, Some(None));
        let up = matches!(gup, Some(Some(_)));
        match b {
            None if group.is_none() => None,
            Some(b) if b.has_snapshot => {
                if b.awaiting_feed_snapshot {
                    return Some(if up { "awaiting_snapshot" } else { "feed_down" });
                }
                if b.dirty.is_some() || b.pending.is_some() {
                    return Some("dirty");
                }
                if let Some(g) = group {
                    if self.group_ref(g).is_some_and(|x| x.lagging) {
                        return Some("lagging");
                    }
                }
                let silence = self.silence_ms(t, now);
                if silence.is_none_or(|x| x > self.usable_silence_ms) {
                    if down {
                        return Some("feed_down");
                    }
                    return Some(if group.is_some() { "lagging" } else { "unknown" });
                }
                Some("ok")
            }
            _ => {
                if down || (b.is_some_and(|b| b.awaiting_feed_snapshot) && !up) {
                    return Some("feed_down");
                }
                Some(if group.is_some() { "awaiting_snapshot" } else { "unknown" })
            }
        }
    }

    pub fn usable(&self, t: Tok, now: f64) -> bool {
        let t = self.src(t);
        self.fresh_alive(t, self.usable_silence_ms, now).is_some()
    }

    pub fn unusable_reason(&self, t: Tok, now: f64) -> Option<&'static str> {
        let t = self.src(t);
        if self.usable(t, now) {
            return None;
        }
        match self.state(t, now) {
            None | Some("ok") => Some("unknown"),
            s => s,
        }
    }

    /// The connections whose liveness flipped since the last drain and had been reported
    /// before (the Python side adds their members to the drained set, in its own order).
    pub fn drain_flips(&mut self, now: f64) -> Vec<Gid> {
        let limit_s = self.usable_silence_ms / 1000.0;
        let mut out = Vec::new();
        for gi in 0..self.groups.len() {
            let Some((at, _)) = self.groups[gi].alive else { continue };
            let alive = now - at <= limit_s;
            let grp = &mut self.groups[gi];
            if grp.alive_reported != Some(alive) {
                if grp.alive_reported.is_some() {
                    out.push(gi as Gid);
                }
                grp.alive_reported = Some(alive);
            }
        }
        out
    }

    pub fn take_usab(&mut self) -> Vec<Tok> {
        std::mem::take(&mut self.usab)
    }

    // ------------------------------------------------------------------ groups: lag, connection
    /// Returns whether the lagging state flipped (the Python side then adds the members to its set).
    pub fn set_group_lag(&mut self, g: Gid, lag_ms: Option<f64>, lagging: Option<bool>) -> bool {
        let grp = self.group(g);
        grp.lag = lag_ms;
        let Some(lagging) = lagging else { return false };
        if lagging == grp.lagging {
            return false;
        }
        grp.lagging = lagging;
        self.epoch += 1;
        true
    }

    pub fn set_group_up(&mut self, g: Gid, up: bool, now: f64) {
        let grp = self.group(g);
        grp.up = Some(if up { Some(now) } else { None });
        if !up {
            grp.lagging = false;
            grp.lag = None;
        }
        self.epoch += 1;
    }

    pub fn group_lag(&self, g: Gid) -> Option<f64> {
        self.group_ref(g).and_then(|x| x.lag)
    }

    pub fn group_up(&self, g: Gid) -> Option<f64> {
        self.group_ref(g).and_then(|x| x.up).flatten()
    }

    pub fn is_group_lagging(&self, g: Gid) -> bool {
        self.group_ref(g).is_some_and(|x| x.lagging)
    }

    // ------------------------------------------------------------------ load
    pub fn acc_add(&mut self, t: Tok, m: i64, e: i64, b: f64) {
        let s = &mut self.slots[t as usize];
        match s.acc.as_mut() {
            None => {
                s.acc = Some(Acc { m, e, b });
                self.acc_n += 1;
            }
            Some(a) => {
                a.m += m;
                a.e += e;
                a.b += b;
            }
        }
    }

    pub fn roll_load(&mut self, now: f64) -> usize {
        if self.acc_n == 0 {
            return 0;
        }
        let tau = if self.load_tau_s > 0.0 { self.load_tau_s } else { 1.0 };
        let mut n = 0;
        for s in self.slots.iter_mut() {
            let Some(a) = s.acc.take() else { continue };
            n += 1;
            match s.load.as_mut() {
                None => {
                    s.load = Some(LoadRec { r: [a.m as f64 / tau, a.e as f64 / tau, a.b / tau], at: now,
                                            tm: a.m, te: a.e, tb: a.b });
                }
                Some(rec) => {
                    let k = if now > rec.at { (-(now - rec.at) / tau).exp() } else { 1.0 };
                    rec.r[0] = rec.r[0] * k + a.m as f64 / tau;
                    rec.r[1] = rec.r[1] * k + a.e as f64 / tau;
                    rec.r[2] = rec.r[2] * k + a.b / tau;
                    rec.at = now;
                    rec.tm += a.m;
                    rec.te += a.e;
                    rec.tb += a.b;
                }
            }
        }
        self.acc_n = 0;
        n
    }

    pub fn token_load(&self, t: Tok, now: f64) -> (f64, f64, f64) {
        let t = self.src(t);
        let s = &self.slots[t as usize];
        let tau = if self.load_tau_s > 0.0 { self.load_tau_s } else { 1.0 };
        match (s.load.as_ref(), s.acc.as_ref()) {
            (None, None) => (0.0, 0.0, 0.0),
            (None, Some(p)) => (p.m as f64 / tau, p.e as f64 / tau, p.b / tau),
            (Some(rec), pend) => {
                let dt = now - rec.at;
                let k = if dt > 0.0 { (-dt / tau).exp() } else { 1.0 };
                let mut out = [rec.r[0] * k, rec.r[1] * k, rec.r[2] * k];
                if let Some(p) = pend {
                    out[0] += p.m as f64 / tau;
                    out[1] += p.e as f64 / tau;
                    out[2] += p.b / tau;
                }
                (out[0], out[1], out[2])
            }
        }
    }

    // ------------------------------------------------------------------ mirrors
    /// Returns the tokens whose usability may have changed (Python: `changed`).
    pub fn set_mirrors(&mut self, pairs: &[(Tok, Tok)]) {
        // new = {d: s for d, s in dict(mirrors).items() if d != s}: dict() first (a later
        // duplicate of d overwrites the value, keeping the first place), then the filter
        let mut all: Vec<(Tok, Tok)> = Vec::new();
        let mut at: FxHashMap<Tok, usize> = FxHashMap::default();
        for &(d, s) in pairs {
            match at.get(&d) {
                Some(&i) => all[i].1 = s,
                None => {
                    at.insert(d, all.len());
                    all.push((d, s));
                }
            }
        }
        let new: Vec<(Tok, Tok)> = all.into_iter().filter(|&(d, s)| d != s).collect();
        let pos: FxHashMap<Tok, usize> = new.iter().enumerate().map(|(i, &(d, _))| (d, i)).collect();
        let old: FxHashMap<Tok, Tok> = self.mirrors.iter().copied().collect();
        let mut changed: Vec<Tok> = Vec::new();
        for &(d, _) in &self.mirrors {
            if !pos.contains_key(&d) {
                changed.push(d);
            }
        }
        for &(d, s) in &new {
            if old.get(&d) != Some(&s) {
                changed.push(d);
            }
        }
        for &(d, _) in &self.mirrors {
            self.slots[d as usize].mirror_src = None;
        }
        let mut by_src: FxHashMap<Tok, Vec<Tok>> = FxHashMap::default();
        for &(d, s) in &new {
            self.slots[d as usize].mirror_src = Some(s);
            by_src.entry(s).or_default().push(d);
            if self.slots[d as usize].book.take().is_some() {
                self.book_n -= 1;
            }
        }
        self.mirrors_of = by_src;
        self.has_mirrors = !new.is_empty();
        self.mirrors = new;
        drop(changed); // (_usab.update(changed): the Python side computes it as Python does)
        self.epoch += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_and_level() {
        let mut st = State::new();
        let t = st.tok("A");
        let mut notes = Vec::new();
        let mut logs = Vec::new();
        st.apply_snapshot(t, &[(0.4, 10.0), (0.45, 5.0), (0.4, 1.0)], &[(0.5, 3.0), (1.2, 4.0)], Some(5), None, None,
                          None, true, 1.0, &mut notes);
        let b = st.book(t).unwrap();
        assert_eq!(b.bids, vec![(0.45, 5.0), (0.4, 11.0)]);
        assert_eq!(b.asks, vec![(0.5, 3.0)]);
        st.apply_level(t, true, 0.46, 2.0, Some(6), 1.0, &mut notes, &mut logs).unwrap();
        assert_eq!(st.top(t), Ok(Some((Some(0.46), Some(0.5)))));
        st.apply_level(t, true, 0.46, 0.0, Some(4), 1.0, &mut notes, &mut logs).unwrap();
        assert_eq!(st.ts_backwards, 1);
        assert_eq!(st.book(t).unwrap().exchange_ts_ms, Some(6));
        assert_eq!(notes.len(), 3);
    }
}

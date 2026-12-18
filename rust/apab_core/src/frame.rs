//! One raw WebSocket message decoded and applied to the store exactly as
//! `apab.polymarket.ws.MarketFeed._process_frame` does through `_handle_event`, `_on_book`,
//! `_on_price_change` and `_on_tick_size_change` (read them: every branch here is one of theirs).
//!
//! Two passes: `parse` reads the message into operations without touching the store and REFUSES
//! (returns `None`) whatever this port does not reproduce bit for bit - a `last_trade_price`
//! event, a value Python would parse in a way not reproduced here (a number spelled with blanks,
//! underscores or non-ASCII digits, a JSON number beyond the double range), a bad side / price /
//! size of a subscribed token (Python's reason quotes `repr` of the raw value), an event type
//! that is not a string, JSON that serde refuses (NaN, a lone surrogate, nesting over 128, a
//! duplicate key...), a message without events. The caller then runs the Python path on the same
//! store: a refusal costs time, never a difference. `apply` then runs the operations; it cannot fail.

use std::borrow::Cow;

use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use crate::num::{json_number, parse_strict, py_repr};
use crate::store::{Gid, Notes, State, Tok};

const TOP_TOLERANCE: f64 = 1e-9;

fn raw_any<'de, D: Deserializer<'de>>(d: D) -> Result<Option<&'de RawValue>, D::Error> {
    <&'de RawValue>::deserialize(d).map(Some) // (null stays a value: Python tells null from missing)
}

#[derive(Deserialize)]
struct EvRaw<'a> {
    #[serde(borrow, default, deserialize_with = "raw_any")]
    event_type: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    asset_id: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    price_changes: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    bids: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    asks: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    timestamp: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    hash: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    tick_size: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    min_order_size: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    new_tick_size: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    market: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    id: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct EntryRaw<'a> {
    #[serde(borrow, default, deserialize_with = "raw_any")]
    asset_id: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    price: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    size: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    side: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    best_bid: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    best_ask: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct LevelRaw<'a> {
    #[serde(borrow, default, deserialize_with = "raw_any")]
    price: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "raw_any")]
    size: Option<&'a RawValue>,
}

/// A JSON value as the handlers look at it.
enum Sc<'a> {
    Missing,
    Null,
    Bool,
    Str(Cow<'a, str>),
    Num(&'a str),
    Other, // a list or an object
}

fn sc(raw: Option<&RawValue>) -> Result<Sc<'_>, ()> {
    let Some(raw) = raw else { return Ok(Sc::Missing) };
    let s = raw.get();
    let b = s.as_bytes();
    Ok(match b.first() {
        Some(b'"') => {
            let inner = &s[1..s.len() - 1];
            if inner.contains('\\') {
                Sc::Str(Cow::Owned(serde_json::from_str::<String>(s).map_err(|_| ())?))
            } else {
                Sc::Str(Cow::Borrowed(inner))
            }
        }
        Some(b'n') => Sc::Null,
        Some(b't') | Some(b'f') => Sc::Bool,
        Some(b'[') | Some(b'{') => Sc::Other,
        Some(_) => Sc::Num(s),
        None => return Err(()),
    })
}

/// `ws._num`: Ok(None) where Python gives None; Err where this port does not reproduce Python.
fn num(v: &Sc) -> Result<Option<f64>, ()> {
    match v {
        Sc::Missing | Sc::Null | Sc::Bool | Sc::Other => Ok(None),
        Sc::Str(s) => {
            if s.is_empty() {
                return Ok(None); // float("") fails, Decimal path: blank -> None
            }
            match parse_strict(s) {
                Some(f) => Ok(if f.is_finite() { Some(f) } else { None }),
                None => Err(()),
            }
        }
        Sc::Num(lit) => match json_number(lit)? {
            Some(f) => Ok(if f.is_finite() { Some(f) } else { None }),
            None => Err(()), // an int beyond the double range: Python raises
        },
    }
}

/// `str(ev.get(key, ""))` where this port can say what Python's `str` gives.
fn str_of<'a>(v: Sc<'a>) -> Result<Cow<'a, str>, ()> {
    match v {
        Sc::Missing => Ok(Cow::Borrowed("")),
        Sc::Null => Ok(Cow::Borrowed("None")),
        Sc::Str(s) => Ok(s),
        _ => Err(()),
    }
}

/// `ws._ms`: an epoch-ms timestamp.
fn ms(v: &Sc) -> Result<Option<i64>, ()> {
    match num(v)? {
        None => Ok(None),
        Some(f) if f < 0.0 => Ok(None),
        Some(f) if f >= 9.0e18 => Err(()),
        Some(f) => Ok(Some(f.trunc() as i64)),
    }
}

fn positive(v: &Sc) -> Result<Option<f64>, ()> {
    Ok(num(v)?.filter(|f| *f > 0.0))
}

/// A best_bid / best_ask as `_top_mismatch` reads it: None = nothing to check.
fn top_raw(v: Option<&RawValue>) -> Result<Option<f64>, ()> {
    match sc(v)? {
        Sc::Missing | Sc::Null => Ok(None),
        Sc::Str(s) if s.is_empty() => Ok(None),
        other => match num(&other)? {
            Some(f) => Ok(Some(f)),
            None => Err(()), // "unparseable": Python's reason quotes repr(raw)
        },
    }
}

/// `ws._levels` for one side; Ok(None) = malformed.
fn levels(v: Option<&RawValue>) -> Result<Option<Vec<(f64, f64)>>, ()> {
    let Some(raw) = v else { return Ok(None) };
    if !raw.get().starts_with('[') {
        return Ok(None);
    }
    let items: Vec<&RawValue> = serde_json::from_str(raw.get()).map_err(|_| ())?;
    let mut out = Vec::with_capacity(items.len());
    for lv in items {
        let s = lv.get();
        let (price, size) = if s.starts_with('{') {
            let l: LevelRaw = serde_json::from_str(s).map_err(|_| ())?;
            (num(&sc(l.price)?)?, num(&sc(l.size)?)?)
        } else if s.starts_with('[') {
            let pair: Vec<&RawValue> = serde_json::from_str(s).map_err(|_| ())?;
            if pair.len() != 2 {
                return Ok(None);
            }
            (num(&sc(Some(pair[0]))?)?, num(&sc(Some(pair[1]))?)?)
        } else {
            return Ok(None);
        };
        match (price, size) {
            (Some(p), Some(q)) if q >= 0.0 => out.push((p, q)),
            _ => return Ok(None),
        }
    }
    Ok(Some(out))
}

pub struct Entry {
    tok: Option<Tok>, // None: not a dict, or not a subscribed token (skipped)
    buy: bool,
    p: f64,
    q: f64,
    best_bid: Option<f64>,
    best_ask: Option<f64>,
}

pub enum Op {
    Book { tok: Tok, sides: Option<(Vec<(f64, f64)>, Vec<(f64, f64)>)>, ts: Option<i64>, tick: Option<f64>,
           mos: Option<f64>, hash: Option<String> },
    PcNoList { tok: Tok },
    Pc { ts: Option<i64>, n: usize, entries: Vec<Entry> },
    Tick { tok: Tok, tick: f64 },
    PerAsset { tok: Option<Tok>, kind: &'static str, raw: Option<String> },
    Broadcast { kind: &'static str, key: (String, String, String), raw: Option<String> },
    /// an event of no type the feed handles (its event_type, for the debug line)
    Other(Option<String>),
}

pub struct Parsed {
    pub ops: Vec<Op>,
    pub n_events: usize,
}

/// The kinds `on_event` wants (None: all).
pub struct Wanted<'a>(pub Option<&'a [String]>);

impl Wanted<'_> {
    fn has(&self, kind: &str) -> bool {
        match self.0 {
            None => true,
            Some(ks) => ks.iter().any(|k| k == kind),
        }
    }
}

/// Parse and check one message; None: refused (run the Python path).
pub fn parse(text: &str, st: &State, assets: &FxHashSet<Tok>, wanted: &Wanted) -> Option<Parsed> {
    parse_inner(text, st, assets, wanted).ok().flatten()
}

fn parse_inner(text: &str, st: &State, assets: &FxHashSet<Tok>, wanted: &Wanted) -> Result<Option<Parsed>, ()> {
    let in_assets = |name: &str| -> Option<Tok> { st.find(name).filter(|t| assets.contains(t)) };
    let events: Vec<&RawValue> = if text.starts_with('[') {
        let all: Vec<&RawValue> = serde_json::from_str(text).map_err(|_| ())?;
        all.into_iter().filter(|e| e.get().starts_with('{')).collect()
    } else if text.starts_with('{') {
        vec![serde_json::from_str::<&RawValue>(text).map_err(|_| ())?]
    } else {
        return Ok(None);
    };
    if events.is_empty() {
        return Ok(None);
    }
    let mut ops = Vec::with_capacity(events.len());
    for raw in &events {
        let ev: EvRaw = serde_json::from_str(raw.get()).map_err(|_| ())?;
        let etype = match sc(ev.event_type)? {
            Sc::Str(s) => s,
            Sc::Missing | Sc::Null => {
                ops.push(Op::Other(None));
                continue;
            }
            _ => return Err(()), // (an unhashable or odd type: Python's lookups may raise)
        };
        match etype.as_ref() {
            "book" => {
                let name = str_of(sc(ev.asset_id)?)?;
                let Some(tok) = in_assets(&name) else { continue };
                let sides = match (levels(ev.bids)?, levels(ev.asks)?) {
                    (Some(b), Some(a)) => Some((b, a)),
                    _ => None,
                };
                let hash = match sc(ev.hash)? {
                    Sc::Missing | Sc::Null => None,
                    Sc::Str(s) => if s.is_empty() { None } else { Some(s.into_owned()) },
                    _ => return Err(()),
                };
                let (ts, tick, mos) = if sides.is_some() {
                    (ms(&sc(ev.timestamp)?)?, positive(&sc(ev.tick_size)?)?, positive(&sc(ev.min_order_size)?)?)
                } else {
                    (None, None, None)
                };
                ops.push(Op::Book { tok, sides, ts, tick, mos, hash });
            }
            "price_change" => {
                let list = match ev.price_changes {
                    Some(r) if r.get().starts_with('[') => Some(r),
                    _ => None,
                };
                let Some(list) = list else {
                    let name = str_of(sc(ev.asset_id)?)?;
                    if let Some(tok) = in_assets(&name) {
                        ops.push(Op::PcNoList { tok });
                    }
                    continue;
                };
                let ts = ms(&sc(ev.timestamp)?)?;
                let items: Vec<&RawValue> = serde_json::from_str(list.get()).map_err(|_| ())?;
                let mut entries = Vec::with_capacity(items.len());
                for it in &items {
                    if !it.get().starts_with('{') {
                        entries.push(Entry { tok: None, buy: false, p: 0.0, q: 0.0, best_bid: None, best_ask: None });
                        continue;
                    }
                    let e: EntryRaw = serde_json::from_str(it.get()).map_err(|_| ())?;
                    let name = str_of(sc(e.asset_id)?)?;
                    let Some(tok) = in_assets(&name) else {
                        entries.push(Entry { tok: None, buy: false, p: 0.0, q: 0.0, best_bid: None, best_ask: None });
                        continue;
                    };
                    let buy = match sc(e.side)? {
                        Sc::Str(s) if s == "BUY" => true,
                        Sc::Str(s) if s == "SELL" => false,
                        _ => return Err(()),
                    };
                    let p = num(&sc(e.price)?)?.ok_or(())?;
                    let q = num(&sc(e.size)?)?.ok_or(())?;
                    if !(0.0 < p && p < 1.0 && (0.0..f64::INFINITY).contains(&q)) {
                        return Err(());
                    }
                    entries.push(Entry { tok: Some(tok), buy, p, q, best_bid: top_raw(e.best_bid)?,
                                         best_ask: top_raw(e.best_ask)? });
                }
                ops.push(Op::Pc { ts, n: items.len(), entries });
            }
            "tick_size_change" => {
                let name = str_of(sc(ev.asset_id)?)?;
                let Some(tok) = in_assets(&name) else { continue };
                let tick = num(&sc(ev.new_tick_size)?)?.ok_or(())?;
                if !(0.0 < tick && tick < 1.0) {
                    return Err(());
                }
                ops.push(Op::Tick { tok, tick });
            }
            "last_trade_price" => return Err(()), // (its received time is the feed's: the Python path)
            "best_bid_ask" => {
                let name = str_of(sc(ev.asset_id)?)?;
                let tok = in_assets(&name);
                let raw = if tok.is_some() && wanted.has("best_bid_ask") { Some(raw.get().to_string()) } else { None };
                ops.push(Op::PerAsset { tok, kind: "best_bid_ask", raw });
            }
            k @ ("new_market" | "market_resolved") => {
                let kind = if k == "new_market" { "new_market" } else { "market_resolved" };
                let key = (str_of(sc(ev.market)?)?.into_owned(), str_of(sc(ev.id)?)?.into_owned(),
                           str_of(sc(ev.timestamp)?)?.into_owned());
                let raw = if wanted.has(kind) { Some(raw.get().to_string()) } else { None };
                ops.push(Op::Broadcast { kind, key, raw });
            }
            other => ops.push(Op::Other(Some(other.to_string()))),
        }
    }
    Ok(Some(Parsed { ops, n_events: events.len() }))
}

/// What a frame did, for the feed's Python side.
#[derive(Default)]
pub struct Outcome {
    pub notes: Notes,
    pub resync: Vec<Tok>,
    /// (timestamp, length of the store's usability log at that point): the feed takes its lag
    /// sample there (a lag flip adds the connection's books to the usability set in that order)
    pub lag_ts: Vec<(i64, usize)>,
    /// the store's usability log (its `_usab.add` calls), taken at the end of the frame
    pub usab: Vec<Tok>,
    /// (0 pop, 1 new deadline, 2 keep deadline), token, reason
    pub pending_ops: Vec<(u8, Tok, Option<String>)>,
    pub dirty_marks: i64,
    pub top_dirty: i64,
    pub pending_set: i64,
    pub pending_cleared: i64,
    pub pending_snapshot: i64,
    pub deltas_without_snapshot: i64,
    pub logs: Vec<(Tok, String)>,
    pub other_events: i64,
    /// the event types ignored (None: no type), for the feed's debug line
    pub unknown: Vec<Option<String>>,
    /// the message's bytes per event (`MarketFeed._event_bytes`)
    pub event_bytes: f64,
    /// (kind, dedup key for the broadcast kinds, raw event when on_event wants it)
    pub forwards: Vec<(&'static str, Option<(String, String, String)>, Option<String>)>,
}

impl Outcome {
    fn dirty(&mut self, st: &mut State, t: Tok, reason: String) {
        self.dirty_marks += 1;
        st.mark_dirty(t, reason, &mut self.notes, &mut self.logs);
        self.resync.push(t);
    }
}

fn mismatch(local: Option<f64>, server: Option<f64>, bid: bool) -> Option<String> {
    let server = server?;
    let name = if bid { "best_bid" } else { "best_ask" };
    let empty = if bid { server <= 0.0 } else { server >= 1.0 };
    if empty {
        return local.map(|l| format!("{name} says empty side, local top {}", py_repr(l)));
    }
    let Some(local) = local else {
        return Some(format!("{name} {} but local side is empty", py_repr(server)));
    };
    if (local - server).abs() > TOP_TOLERANCE {
        return Some(format!("{name} {} != local {}", py_repr(server), py_repr(local)));
    }
    None
}

/// Apply the operations (the store's clock reads `now` for the whole frame). `pending`: the
/// connection's pending tokens (its dict's keys), changed here as the dict is by the ops returned.
pub fn apply(st: &mut State, parsed: Parsed, size: f64, now: f64, pending: &mut FxHashSet<Tok>, _gid: Gid) -> Outcome {
    let mut out = Outcome::default();
    let eb = size / parsed.n_events as f64;
    out.event_bytes = eb;
    for op in parsed.ops {
        match op {
            Op::Other(etype) => {
                out.other_events += 1;
                out.unknown.push(etype);
            }
            Op::Book { tok, sides, ts, tick, mos, hash } => {
                let Some((bids, asks)) = sides else {
                    out.dirty(st, tok, "malformed book snapshot".to_string());
                    continue;
                };
                st.acc_add(tok, 1, (bids.len() + asks.len()) as i64, eb);
                if !pending.is_empty() && pending.remove(&tok) {
                    out.pending_ops.push((0, tok, None));
                    if st.is_pending(tok) {
                        out.pending_snapshot += 1;
                    }
                }
                st.apply_snapshot(tok, &bids, &asks, ts, tick, mos, hash, true, now, &mut out.notes);
            }
            Op::PcNoList { tok } => out.dirty(st, tok, "price_change without price_changes[]".to_string()),
            Op::Tick { tok, tick } => {
                st.acc_add(tok, 1, 0, eb);
                st.set_tick_size(tok, tick, &mut out.notes);
            }
            Op::PerAsset { tok, kind, raw } => match tok {
                Some(t) => {
                    st.acc_add(t, 1, 0, eb);
                    if raw.is_some() {
                        out.forwards.push((kind, None, raw));
                    }
                }
                None => out.other_events += 1,
            },
            Op::Broadcast { kind, key, raw } => {
                out.other_events += 1;
                out.forwards.push((kind, Some(key), raw));
            }
            Op::Pc { ts, n, entries } => {
                if let Some(ts) = ts {
                    out.lag_ts.push((ts, st.usab.len()));
                }
                let per_entry = if n > 0 { eb / n as f64 } else { 0.0 };
                let mut last_top: Vec<(Tok, usize)> = Vec::new();
                let mut last_at: FxHashMap<Tok, usize> = FxHashMap::default();
                let mut broken: FxHashSet<Tok> = FxHashSet::default();
                for (i, e) in entries.iter().enumerate() {
                    let Some(t) = e.tok else { continue };
                    st.acc_add(t, 0, 1, per_entry);
                    if broken.contains(&t) {
                        continue;
                    }
                    if !st.has_snapshot(t) {
                        out.deltas_without_snapshot += 1;
                        out.resync.push(t);
                        broken.insert(t);
                        continue;
                    }
                    let _ = st.apply_level(t, e.buy, e.p, e.q, ts, now, &mut out.notes, &mut out.logs);
                    match last_at.get(&t) {
                        Some(&j) => last_top[j].1 = i,
                        None => {
                            last_at.insert(t, last_top.len());
                            last_top.push((t, i));
                        }
                    }
                }
                for (t, i) in last_top {
                    st.acc_add(t, 1, 0, 0.0);
                    if broken.contains(&t) {
                        continue;
                    }
                    let Ok(Some((bid, ask))) = st.top(t) else { continue };
                    let e = &entries[i];
                    let reason = mismatch(bid, e.best_bid, true).or_else(|| mismatch(ask, e.best_ask, false));
                    let Some(reason) = reason else {
                        if !pending.is_empty() && pending.remove(&t) {
                            out.pending_ops.push((0, t, None));
                            if st.clear_pending(t, &mut out.notes) {
                                out.pending_cleared += 1;
                            }
                        }
                        continue;
                    };
                    if st.mark_pending(t, reason.clone()) {
                        pending.insert(t);
                        out.pending_ops.push((1, t, Some(reason)));
                        out.pending_set += 1;
                    } else if st.is_pending(t) {
                        pending.insert(t);
                        out.pending_ops.push((2, t, Some(reason)));
                    } else {
                        out.top_dirty += 1;
                        out.dirty(st, t, format!("top-of-book check failed: {reason}"));
                    }
                }
            }
        }
    }
    out.usab = st.take_usab();
    out
}

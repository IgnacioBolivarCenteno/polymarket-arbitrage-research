//! The evaluation's cost reading: `apab.observe.gap.GapFunction._costs_view`'s
//! per-token arithmetic, `_ask_cost`, `quickfilter._best_bid`, `quickfilter._inconsistent`,
//! `FeeSchedule.taker_fee_per_share`, and the exact solvers of the `partition` and `chain`
//! shapes (`_solve_partition`, `_solve_chain`). Every function here is a line-by-line port of its
//! Python original with the SAME floating-point operations in the SAME order (no reassociation,
//! no fused multiply-add, strict comparisons where Python has them), so every result is the same
//! double. The binding (`py_eval.rs`) walks the members and the view as `_costs_view` does.

use crate::num::flip;
use crate::store::{Book, State, Tok};

pub const INF: f64 = f64::INFINITY;

/// `FeeSchedule.taker_fee_per_share(p)` for a finite `p` (the callers pass valid prices only):
/// `rate * (p * (1 - p)) ** exponent`, with the special cases of Python's float `**` (CPython
/// `float_pow`) before the C library's `pow`, which both sides call.
pub fn fee_per_share(rate: f64, exponent: f64, price: f64) -> f64 {
    if rate == 0.0 {
        return 0.0;
    }
    // p = min(1.0, max(0.0, float(price))): Python's max/min keep the first argument on a tie
    let p0 = if 0.0 >= price || price.is_nan() { 0.0 } else { price };
    let p = if 1.0 <= p0 { 1.0 } else { p0 };
    rate * py_pow(p * (1.0 - p), exponent)
}

/// Python's `iv ** iw` for floats where it does not raise (CPython `float_pow`).
pub fn py_pow(iv: f64, iw: f64) -> f64 {
    if iw == 0.0 {
        return 1.0;
    }
    if iv.is_nan() {
        return iv;
    }
    if iw.is_nan() {
        return if iv == 1.0 { 1.0 } else { iw };
    }
    if iv == 1.0 {
        return 1.0;
    }
    iv.powf(iw)
}

// `!(a < b)` on purpose throughout: it is Python's `not a < b`, true for a NaN as there.
/// `gap._ask_cost`: (lowest valid ask price, lowest price + fee among valid asks priced at most
/// `max_price`, the size of that level); `levels` in the snapshot's order (ascending).
#[allow(clippy::neg_cmp_op_on_partial_ord)]
pub fn ask_cost<I: Iterator<Item = (f64, f64)>>(levels: I, rate: f64, exponent: f64, max_price: f64) -> (f64, f64, f64) {
    let mut raw = INF;
    let mut eff = INF;
    let mut size = 0.0;
    let cut = max_price + 1e-12;
    for (p, s) in levels {
        if p >= eff {
            break;
        }
        if !(p < eff) {
            continue; // NaN
        }
        if !(0.0 < p && p < 1.0 && s > 0.0 && s.is_finite()) {
            continue;
        }
        if p < raw {
            raw = p;
        }
        if p <= cut {
            let unit = p + fee_per_share(rate, exponent, p);
            if unit < eff {
                eff = unit;
                size = s;
            }
        }
    }
    (raw, eff, size)
}

/// `quickfilter._best_bid`: the first valid bid price.
pub fn best_bid<I: Iterator<Item = (f64, f64)>>(levels: I) -> Option<f64> {
    for (p, s) in levels {
        if 0.0 < p && p < 1.0 && s > 0.0 && s.is_finite() {
            return Some(p);
        }
    }
    None
}

/// `quickfilter._inconsistent` (raw prices, +inf / None for a missing side).
pub fn inconsistent(yes_ask: f64, yes_bid: Option<f64>, no_ask: f64, no_bid: Option<f64>, both: bool, tol: f64) -> bool {
    if let Some(yb) = yes_bid {
        if yes_ask < INF && yb >= yes_ask - tol {
            return true;
        }
    }
    if let Some(nb) = no_bid {
        if no_ask < INF && nb >= no_ask - tol {
            return true;
        }
    }
    if !both {
        return false;
    }
    if yes_ask < INF && no_ask < INF && yes_ask + no_ask < 1.0 - tol {
        return true;
    }
    matches!((yes_bid, no_bid), (Some(yb), Some(nb)) if yb + nb > 1.0 + tol)
}

/// What `_top` returns for one token: (lowest valid ask, its cost with the fee, the size there,
/// the best valid bid).
pub type Top = (f64, f64, f64, Option<f64>);

/// The source of `t` along the mirrors and how many flips lie between (the store's
/// `fresh_depth` / `get_depth` recursion); Err for a chain longer than Python's recursion allows.
pub fn source_depth(st: &State, t: Tok) -> Result<(Tok, usize), ()> {
    let mut t = t;
    let mut depth = 0usize;
    while let Some(s) = st.source_of(t) {
        if depth > 900 {
            return Err(());
        }
        t = s;
        depth += 1;
    }
    Ok((t, depth))
}

fn flip_n(p: f64, n: usize) -> f64 {
    let mut p = p;
    for _ in 0..n {
        p = flip(p);
    }
    p
}

/// `_top` of the snapshot `get(t)` would return: the source's book with its sides swapped and
/// its prices flipped once per mirror between (as `_mirrored` builds the derived snapshot, in
/// the same order).
pub fn top_of_book(b: &Book, depth: usize, rate: f64, exponent: f64, max_price: f64) -> Top {
    let (asks, bids): (&[(f64, f64)], &[(f64, f64)]) = if depth % 2 == 0 { (&b.asks, &b.bids) } else { (&b.bids, &b.asks) };
    if depth == 0 {
        let (raw, eff, size) = ask_cost(asks.iter().copied(), rate, exponent, max_price);
        return (raw, eff, size, best_bid(bids.iter().copied()));
    }
    let (raw, eff, size) = ask_cost(asks.iter().map(|&(p, s)| (flip_n(p, depth), s)), rate, exponent, max_price);
    (raw, eff, size, best_bid(bids.iter().map(|&(p, s)| (flip_n(p, depth), s))))
}

// ------------------------------------------------------------------------------ solvers

/// `GapFunction._solve_partition`: (c*, [(token index, shares)]).
/// `neumaier`: the interpreter's `sum()` of floats compensates (CPython 3.12 and later).
pub fn solve_partition(costs: &[f64], k: usize, exact: bool, neumaier: bool) -> (f64, Vec<(usize, f64)>) {
    let mut best = INF;
    let mut basket: Vec<(usize, f64)> = Vec::new();
    if exact {
        // sum(costs[0::2]) as the running interpreter computes it
        let total = py_float_sum(costs.iter().step_by(2).copied(), neumaier);
        if total < best {
            best = total;
            basket = (0..k).map(|j| (2 * j, 1.0)).collect();
        }
    }
    for j in 0..k {
        let pair = costs[2 * j] + costs[2 * j + 1];
        if pair < best {
            best = pair;
            basket = vec![(2 * j, 1.0), (2 * j + 1, 1.0)];
        }
    }
    // sorted((costs[2j+1], j) for j in range(k) if costs[2j+1] < INF): by cost, ties by j; the
    // costs are finite here (no NaN reaches a book cost: valid prices only)
    let mut nos: Vec<(f64, usize)> = (0..k).filter(|&j| costs[2 * j + 1] < INF).map(|j| (costs[2 * j + 1], j)).collect();
    nos.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal).then(a.1.cmp(&b.1)));
    let mut acc = 0.0;
    let mut best_m = 0usize;
    for (m0, &(b, _j)) in nos.iter().enumerate() {
        let m = m0 + 1;
        acc += b;
        if m >= 2 && acc / ((m - 1) as f64) < best {
            best = acc / ((m - 1) as f64);
            best_m = m;
        }
    }
    if best_m != 0 {
        let w = 1.0 / ((best_m - 1) as f64);
        basket = nos[..best_m].iter().map(|&(_b, j)| (2 * j + 1, w)).collect();
    }
    (best, basket)
}

/// CPython's `sum()` of Python floats with the default start 0 (`builtin_sum_impl`): the int
/// start plus the first float is that float exactly, then a double accumulator adds each item in
/// order; since 3.12 with Neumaier's compensation (the compensation is added at the end when it
/// is nonzero and finite), before 3.12 plainly.
pub fn py_float_sum<I: Iterator<Item = f64>>(xs: I, neumaier: bool) -> f64 {
    if !neumaier {
        let mut acc = 0.0f64;
        for x in xs {
            acc += x;
        }
        return acc;
    }
    let mut f_result = 0.0f64;
    let mut c = 0.0f64;
    for x in xs {
        // Avoid losing the sign on a negative result, and don't let adding the compensation
        // convert an infinite or overflowed sum to a NaN.
        let t = f_result + x;
        if f_result.abs() >= x.abs() {
            c += (f_result - t) + x;
        } else {
            c += (x - t) + f_result;
        }
        f_result = t;
    }
    if c != 0.0 && c.is_finite() {
        f_result += c;
    }
    f_result
}

/// `GapFunction._solve_chain`: `intervals` = (token index, first, last position it pays at).
#[allow(clippy::neg_cmp_op_on_partial_ord)]
pub fn solve_chain(costs: &[f64], n_w: usize, intervals: &[(usize, usize, usize)]) -> (f64, Vec<(usize, f64)>) {
    let mut best_p: Vec<(f64, i64)> = vec![(INF, -1); n_w + 1];
    let mut best_s: Vec<(f64, i64)> = vec![(INF, -1); n_w + 1];
    best_p[0] = (0.0, -1);
    best_s[n_w] = (0.0, -1);
    for &(i, lo, hi) in intervals {
        let c = costs[i];
        if !(c < INF) {
            continue;
        }
        if lo == 0 && c < best_p[hi + 1].0 {
            best_p[hi + 1] = (c, i as i64);
        }
        if hi + 1 == n_w && c < best_s[lo].0 {
            best_s[lo] = (c, i as i64);
        }
    }
    let mut q = n_w as i64 - 1;
    while q > 0 {
        let qu = q as usize;
        if best_p[qu + 1].0 < best_p[qu].0 {
            best_p[qu] = best_p[qu + 1];
        }
        q -= 1;
    }
    for q in 1..n_w {
        if best_s[q - 1].0 < best_s[q].0 {
            best_s[q] = best_s[q - 1];
        }
    }
    let mut best = INF;
    let mut pick: (i64, i64) = (-1, -1);
    for q in 0..=n_w {
        let v = best_p[q].0 + best_s[q].0;
        if v < best {
            best = v;
            pick = (best_p[q].1, best_s[q].1);
        }
    }
    // [(i, 1.0) for i in dict.fromkeys(pick) if i >= 0]
    let mut basket: Vec<(usize, f64)> = Vec::new();
    if pick.0 >= 0 {
        basket.push((pick.0 as usize, 1.0));
    }
    if pick.1 >= 0 && pick.1 != pick.0 {
        basket.push((pick.1 as usize, 1.0));
    }
    (best, basket)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ask_cost_stops_at_the_best_cost() {
        let lv = [(0.4, 10.0), (0.41, 0.0), (0.45, 5.0), (0.9, 1.0)];
        assert_eq!(ask_cost(lv.iter().copied(), 0.0, 1.0, 1.0), (0.4, 0.4, 10.0));
        let (raw, eff, size) = ask_cost(lv.iter().copied(), 0.25, 1.0, 0.42);
        assert_eq!(raw, 0.4);
        assert_eq!(eff, 0.4 + 0.25 * (0.4 * 0.6));
        assert_eq!(size, 10.0);
        assert_eq!(ask_cost([].iter().copied(), 0.0, 1.0, 1.0), (INF, INF, 0.0));
    }

    #[test]
    fn sums_like_python() {
        // 0.1 + 0.2 + 0.3 with compensation (Python 3.12+: 0.6000000000000001 -> 0.6)
        assert_eq!(py_float_sum([0.1, 0.2, 0.3].into_iter(), true), 0.6);
        assert_eq!(py_float_sum([INF, 1.0].into_iter(), true), INF);
        assert_eq!(py_float_sum(std::iter::empty(), true), 0.0);
    }

    #[test]
    fn partition_and_chain() {
        let (v, b) = solve_partition(&[0.3, 0.75, 0.33, 0.72, 0.4, 0.66], 3, true, true);
        assert_eq!(b, vec![(0, 1.0), (2, 1.0), (4, 1.0)]);
        assert_eq!(v, py_float_sum([0.3, 0.33, 0.4].into_iter(), true));
        let (v, b) = solve_chain(&[0.5, 0.6], 2, &[(0, 0, 0), (1, 1, 1)]);
        assert_eq!((v, b), (1.1, vec![(0, 1.0), (1, 1.0)]));
    }
}

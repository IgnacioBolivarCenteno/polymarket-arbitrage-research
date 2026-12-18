//! Numbers exactly as Python makes them: `float(str)` for the strict decimal spelling, `round(x, 6)`
//! and `repr(float)`. Anything Python would parse in a way this module does not reproduce is
//! refused (`None`), and the caller hands the whole frame to the Python path.

/// `float(s)` for the strict spelling `[+-]?(digits[.digits]|.digits)([eE][+-]?digits)?` (ASCII
/// only, no blanks, no underscores, no `inf`/`nan`): Rust's `f64::from_str` and CPython's
/// `float()` both give the correctly rounded double of the decimal value then. `None` for any
/// other spelling (Python may still accept it: blanks, `1_0`, non-ASCII digits, `inf`, ...).
pub fn parse_strict(s: &str) -> Option<f64> {
    let b = s.as_bytes();
    let mut i = 0;
    if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
        i += 1;
    }
    let int_start = i;
    while i < b.len() && b[i].is_ascii_digit() {
        i += 1;
    }
    let mut digits = i - int_start;
    if i < b.len() && b[i] == b'.' {
        i += 1;
        let frac_start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        digits += i - frac_start;
    }
    if digits == 0 {
        return None;
    }
    if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
        i += 1;
        if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
            i += 1;
        }
        let exp_start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == exp_start {
            return None;
        }
    }
    if i != b.len() {
        return None;
    }
    s.parse::<f64>().ok()
}

/// A JSON number literal as Python's `float(json.loads(lit))` gives it: a float literal is
/// `float(lit)`; an integer literal is a Python int, whose `float()` is the correctly rounded
/// double too, except that `-0` is the int 0 (+0.0) and a value beyond the double range raises
/// (`None` here: the caller refuses the frame). `Err(())` when the literal is not a number.
pub fn json_number(lit: &str) -> Result<Option<f64>, ()> {
    let is_int = !lit.bytes().any(|c| c == b'.' || c == b'e' || c == b'E');
    let v: f64 = lit.parse().map_err(|_| ())?;
    if is_int {
        if v.is_infinite() {
            return Ok(None); // float(int) raises OverflowError in Python: refused
        }
        if v == 0.0 {
            return Ok(Some(0.0)); // int -0 is 0
        }
    }
    Ok(Some(v))
}

/// Python's `round(x, 6)` (the correctly rounded 6-decimal value, ties to even on the exact binary
/// value, read back as a double). Rust's fixed-precision formatting is exact with ties to even, so
/// the decimal string is the one CPython's dtoa makes; parsing it back is correctly rounded in both.
pub fn round6(x: f64) -> f64 {
    if !x.is_finite() {
        return x;
    }
    let s = format!("{:.6}", x);
    s.parse::<f64>().unwrap_or(x)
}

/// `1 - p` on the store's price grid (`books._flip`).
pub fn flip(p: f64) -> f64 {
    round6(1.0 - p)
}

/// Python's `repr(float)` (shortest round-trip digits; fixed notation for 1e-4 <= |x| < 1e16,
/// otherwise `d.ddde[+-]XX`).
pub fn py_repr(x: f64) -> String {
    if x.is_nan() {
        return "nan".to_string();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf".to_string() } else { "-inf".to_string() };
    }
    if x == 0.0 {
        return if x.is_sign_negative() { "-0.0".to_string() } else { "0.0".to_string() };
    }
    let neg = x < 0.0;
    let mut e = format!("{:e}", x.abs()); // shortest digits: "4.5e-1", "1e16"
    // Python takes, among the shortest strings that read back as x, the one nearest to x (ties to
    // even): that is the correctly rounded string of that many digits, when it reads back as x.
    // Rust's shortest form may be the other one of a tie (0.5685501098632813 for ...8125).
    let n_digits = e.split('e').next().unwrap_or("").chars().filter(|c| c.is_ascii_digit()).count();
    if n_digits > 1 {
        let exact = format!("{:.*e}", n_digits - 1, x.abs());
        if exact.parse::<f64>().ok() == Some(x.abs()) {
            e = exact;
        }
    }
    let (mant, exp) = e.split_once('e').unwrap_or((&e, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let digits: String = mant.chars().filter(|c| *c != '.').collect();
    let n = digits.len() as i32;
    let decpt = exp + 1; // value = 0.DIGITS x 10^decpt
    let mut out = String::with_capacity(24);
    if neg {
        out.push('-');
    }
    if decpt <= -4 || decpt > 16 {
        out.push_str(&digits[..1]);
        if n > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        let e1 = decpt - 1;
        out.push(if e1 < 0 { '-' } else { '+' });
        let a = e1.unsigned_abs();
        if a < 10 {
            out.push('0');
        }
        out.push_str(&a.to_string());
    } else if decpt <= 0 {
        out.push_str("0.");
        for _ in 0..(-decpt) {
            out.push('0');
        }
        out.push_str(&digits);
    } else if decpt < n {
        out.push_str(&digits[..decpt as usize]);
        out.push('.');
        out.push_str(&digits[decpt as usize..]);
    } else {
        out.push_str(&digits);
        for _ in 0..(decpt - n) {
            out.push('0');
        }
        out.push_str(".0");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict() {
        assert_eq!(parse_strict("0.48"), Some(0.48));
        assert_eq!(parse_strict(".5"), Some(0.5));
        assert_eq!(parse_strict("5."), Some(5.0));
        assert_eq!(parse_strict("-1e-3"), Some(-0.001));
        assert_eq!(parse_strict("1E+2"), Some(100.0));
        for bad in ["", ".", "e5", "1e", " 1", "1 ", "1_0", "inf", "nan", "0x10", "1.2.3", "+", "--1"] {
            assert_eq!(parse_strict(bad), None, "{bad}");
        }
    }

    #[test]
    fn repr() {
        for (x, s) in [(0.45, "0.45"), (1.0, "1.0"), (1e-5, "1e-05"), (0.0001, "0.0001"), (1e16, "1e+16"),
                       (1234567890123456.0, "1234567890123456.0"), (0.1 + 0.2, "0.30000000000000004"),
                       (-2.5, "-2.5"), (1.5e300, "1.5e+300"), (123.0, "123.0"), (1e-7, "1e-07"),
                       (0.56855010986328125, "0.5685501098632812")] {
            assert_eq!(py_repr(x), s);
        }
    }

    #[test]
    fn rounding() {
        assert_eq!(round6(0.0078125), 0.007812); // a tie: to even
        assert_eq!(round6(0.53000000000000003), 0.53);
        assert_eq!(flip(0.47), 0.53);
        assert_eq!(round6(-1e-9).to_bits(), (-0.0f64).to_bits());
    }
}

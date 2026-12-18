# The compiled core (`apab_core`): build, check, fall back

What the optional Rust module does, the three settings that switch its parts on, how to build and
check it, and how to fall back to pure Python. For operators who want the faster book store and
for developers who change the Rust code.

`apab_core` is an optional compiled module (Rust, built with PyO3 and maturin) that holds the
observer's order books and decodes the market feed's WebSocket messages without the Python
interpreter lock. The package `apab` stays pure Python: without the core everything runs as
before, on the Python book store. Which store runs is the setting `observe.core`:

| `observe.core` | the book store |
|---|---|
| `"auto"` (default) | the core when it imports, else the Python store (one log line says so) |
| `"rust"` | the core; the observer refuses to start when it does not import |
| `"python"` | the Python store, whatever is installed |

Every recorded value is the same either way (`tests/test_core_parity.py`,
`tests/test_observe_replay_bench.py::test_the_pinned_digests_are_the_same_with_the_compiled_core_on_and_off`).

## The sockets in the core (0.2.0): `observe.core_sockets`

From version 0.2.0 the core can also read the feed's WebSocket connections itself:
TLS (`rustls` with `ring`, the `webpki-roots` trust anchors: the macOS keychain is not
consulted), the WebSocket protocol (`tungstenite`), the read and the receipt stamp run on the
core's own I/O thread(s), without the interpreter lock. Python keeps every decision of the feed
(what to open, PING / PONG, lag, backoff, refusals, resyncs); the books change only inside one
call on the event loop (the drain), exactly as with Python's sockets.

| `observe.core_sockets` | the feed's sockets |
|---|---|
| `"python"` (default) | the `websockets` library on the event loop |
| `"rust"` | the core's actors; the observer refuses to start when `observe.core` does not resolve to the core, the core is older than 0.2.0, or a proxy is configured for the feed's URL |
| `"auto"` | the core's when all of that holds, else Python's (one log line says why) |

`observe.core_io_threads` (1-4, default 1): the core's I/O threads per process. The core's sockets
never use a proxy; with a proxy variable set (`https_proxy`,
`wss_proxy`, ...) they are not used. If the I/O runtime cannot go on, the process exits with
code 70 (the supervisor restarts it); a panic of one connection's actor only closes that
connection (logged once with its text; Python reconnects as after any close).

Check: the doctor's `core` check ends with "the sockets will be rust (observe.core_sockets =
rust)"; `observe status` prints `core: rust 0.2.0 (...); sockets rust (1 I/O thread(s), drain p99
... ms, queue high ... frames)`; the status file has `feed.core.sockets` ([`observe_status.md`](observe_status.md)).
Go back: `observe.core_sockets = "python"` and restart ([`observe_runbook.md`](observe_runbook.md) section 5). Tests:
`tests/test_core_net.py` (the actors against a loopback TLS server), `tests/test_core_sockets_feed.py`,
`tests/test_core_sockets_identity.py`; `APAB_TEST_CORE_SOCKETS=rust` runs the whole suite with
every feed on the core's sockets (over a Python fake of the actors where a test fakes the
connection).

## The evaluation's cost reading in the core (0.3.0): `observe.core_eval`

From 0.3.0 the core can also do the evaluation's cost reading: what
`GapFunction._costs_view` and the skip test `GapFunction.unchanged` do (each member's books: are
they the ones read last time, are they fresh, their lowest valid ask with its taker fee, the best
bid, the consistency test) and, for the `partition` and `chain` shapes, the exact optimum, in ONE
call per evaluation that reads the books where they live. The snapshots the Python path builds
for its view are handed over as they are when the store has them already, else as a marker
the view resolves only if a later reader asks (the quick filter does for every partition; most
other evaluations end without one). Python keeps each market's tradeability, its fee schedule
(`_fees_of`), the clock, and the `vertices` / `lp` solvers (numpy). Every value is the same double
as Python's (`tests/test_core_eval_parity.py`; the pinned replay digests and a recording of a live
workers test with it on).

| `observe.core_eval` | the evaluation's cost reading |
|---|---|
| `"python"` (default) | the gap function's Python code |
| `"rust"` | the core; the observer refuses to start when `observe.core` does not resolve to the core or the core is older than 0.3.0 |
| `"auto"` | the core's when that holds, else Python's (one log line says why) |

Check: the doctor's `core` check ends with "the evaluation will be rust (observe.core_eval =
rust)"; `observe status` prints `core: rust 0.3.0 (...); eval rust (N evaluations, M skip tests)`;
the status file has `feed.core.eval` ([`observe_status.md`](observe_status.md)). Go back: `observe.core_eval =
"python"` and restart ([`observe_runbook.md`](observe_runbook.md) section 5). Tests: `tests/test_core_eval_parity.py` (skipped without
the core 0.3.0), `tests/test_core_eval_setting.py`; `APAB_TEST_CORE_EVAL=rust` runs the whole suite
with every evaluation on a compiled store in the core.

## Build and install (from the repository root, the venv active)

Needs a Rust toolchain (stable, 1.85 or newer; `rustup` installs one) and maturin. No system
library is needed; one build (abi3) serves Python 3.11 and every later version, 3.15 included.

```sh
cd ~/apab && . .venv/bin/activate
pip install maturin
maturin develop --release -m rust/apab_core/Cargo.toml
python -c "import apab_core; print(apab_core.__version__)"     # 0.3.0
```

`maturin develop` builds the module and installs it into the active venv (as an editable
package: a later `maturin develop` replaces it). On a Linux test machine (x86-64, Python 3.13,
cargo 1.97) the release build takes about 50 s from scratch (the sockets add tokio, tungstenite, rustls and ring: about 60 more crates; ring compiles a little
C and assembly with the system's C compiler, which Xcode's command line tools provide on macOS).

The same on macOS arm64 (Apple silicon): identical commands; the build makes an
`aarch64-apple-darwin` module. The parity tests were run on Linux only: on macOS, run
`tests/test_core_parity.py` (below) before relying on the core (macOS libm and a Python 3.15
interpreter were not exercised).

A wheel instead of the editable install (for example to copy to another machine of the same
kind): `maturin build --release -m rust/apab_core/Cargo.toml` writes it under
`rust/apab_core/target/wheels/`; `pip install <that wheel>`.

## Check

```sh
apab observe doctor          # check "core": which store will run (and runs now, when the observer is up)
apab observe status          # line "core: rust 0.3.0 (observe.core = auto, 99.9% of the frames in the core)"
python -c "import apab_core; print(apab_core.__version__)"
```

The status file has the same under `feed.core` (`kind`, `version`, `setting`, `frames_core`,
`frames_refused`), and each worker's row `core`. `frames_refused` counts the messages the core
left to the Python path (it does that for anything it does not reproduce bit for bit, for
example a `last_trade_price` event): a few percent at most is normal.

Tests: `python -m pytest -q -p no:cacheprovider tests/test_core_parity.py` (skipped with a
message when the core is not built); `cd rust/apab_core && cargo test` for the Rust unit tests.
The whole suite runs both ways: `APAB_TEST_CORE=python` or `APAB_TEST_CORE=rust` in the
environment makes `"auto"` mean that value for the test run.

## Go back to the Python store

Set `observe.core = "python"` in the config (section `[observe]`) and restart the observer
([`observe_runbook.md`](observe_runbook.md) section 5). Or uninstall the module: `pip uninstall -y apab_core` (with `"auto"` the
Python store is then used; with `"rust"` the observer refuses to start, as it should).

If the build fails: nothing else changes. Leave `observe.core` at `"auto"` (or set `"python"`):
the observer runs on the Python store.

## Network the build needs

crates.io, for the crates pinned in `rust/apab_core/Cargo.lock` (pyo3 0.30.1, serde, serde_json,
rustc-hash, tokio, tokio-tungstenite, tokio-rustls, rustls, webpki-roots, futures-util and their
dependencies), and PyPI for maturin. At run time the core's sockets reach only the feed's URL.

To build without the network: on a machine with the network, `cd rust/apab_core && cargo vendor`
(it writes `vendor/` and prints the `[source]` lines to put in `rust/apab_core/.cargo/config.toml`),
copy the directory over, and build with cargo's offline mode (`CARGO_NET_OFFLINE=true maturin
develop --release -m rust/apab_core/Cargo.toml`); maturin itself from a downloaded wheel
(`pip install maturin-*.whl`). This offline path is untested.

## What is where

- `rust/apab_core/src/store.rs`: the book store (the rules of `apab/polymarket/books.py`, line by line).
- `rust/apab_core/src/frame.rs`: one message decoded and applied as `MarketFeed._process_frame` does.
- `rust/apab_core/src/num.rs`: Python's `float(str)`, `round(x, 6)` and `repr(float)`.
- `rust/apab_core/src/py.rs`: the Python binding (`apab_core.Core`).
- `rust/apab_core/src/eval.rs`: the evaluation's arithmetic (`_ask_cost`, the fee, the consistency
  test, the partition and chain solvers); `py_eval.rs` its binding (`apab_core.GapEval`, one per
  gap function: `_costs_view` and `unchanged` statement by statement).
- `rust/apab_core/src/net.rs`: the connection actors; `py_net.rs` their binding (`apab_core.Net`).
- `src/apab/polymarket/core_sockets.py`: `CoreSockets` (the drain, the connections as the feed
  sees them) and `make_sockets` (the setting).
- `src/apab/polymarket/books_core.py`: `CoreBookStore` (the store's Python face: listeners, log
  lines, last trades) and `make_store` (the setting).
- Build output (`rust/apab_core/target/`, wheels, `.so`) is never committed.

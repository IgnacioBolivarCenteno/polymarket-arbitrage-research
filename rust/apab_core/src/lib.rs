//! `apab_core`: the compiled core of the apab observer's feed path (books and
//! decoding; `net`, the connection actors that read the feed's sockets off the
//! interpreter lock, bound to Python as `Net` in `py_net`).
//!
//! `store` holds the order books (exactly `apab.polymarket.books.OrderBookStore`'s semantics),
//! `frame` decodes and applies one raw WebSocket message as `MarketFeed._process_frame` does,
//! `num` makes the numbers Python makes; `eval` is the evaluation's cost reading
//! (`apab.observe.gap`'s per-token arithmetic and the exact partition / chain solvers), bound as
//! `GapEval` in `py_eval`. The Python binding (`Core`, feature `python`) is used by
//! `apab.polymarket.books_core.CoreBookStore`, which keeps the listeners, the log lines and the
//! last trades in Python.
//!
//! Threads and the interpreter lock: the store lives behind one `Mutex`. `Core.process` copies
//! its arguments while it holds the interpreter lock; for a large message (`release`, the Python
//! side passes it for 16 KiB and more) it then RELEASES the lock (`Python::detach`) and, holding
//! the mutex, decodes the message and applies it, taking the interpreter lock back only after the
//! mutex is released; a small message is applied holding both (a hand-over of the interpreter
//! lock per message costs more than the work it frees: the feed benchmark's convoy measurement). Every other method holds the interpreter lock and takes the
//! mutex for a short, Python-free stretch (no Python code runs while the mutex is held: values
//! are converted before, Python objects are built after), so no thread ever waits for the
//! interpreter lock while holding the mutex: no deadlock. Readers see the store between two
//! frames, never in the middle of one. No `unsafe` code.

// Style lints this port keeps on purpose: `Result<_, ()>` means "refused, run the Python path"
// (no error to carry); the long signatures and tuples mirror the Python functions they port.
#![allow(clippy::result_unit_err, clippy::too_many_arguments, clippy::type_complexity)]

pub mod eval;
pub mod frame;
#[cfg(unix)]
pub mod net;
pub mod num;
pub mod store;

#[cfg(feature = "python")]
mod py;
#[cfg(feature = "python")]
mod py_eval;
#[cfg(all(feature = "python", unix))]
mod py_net;

#[cfg(feature = "python")]
pub use py::*;

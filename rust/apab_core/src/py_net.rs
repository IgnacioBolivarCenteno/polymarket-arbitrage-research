//! The Python binding of the connection actors: `apab_core.Net` (its user is
//! `apab/polymarket/core_sockets.py`). Every method holds the interpreter lock only for its own
//! arguments and results; the actors never touch Python. `drain` takes the queue under its mutex
//! (no Python call while it is held) and builds the Python objects after.

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};

use crate::net;

/// Event kinds of `Net.drain` (the first element of each tuple).
pub const EV_CONNECTED: u8 = 0;
pub const EV_FRAME: u8 = 1;
pub const EV_REFUSED: u8 = 2;
pub const EV_FAILED: u8 = 3;
pub const EV_CLOSED: u8 = 4;
pub const EV_LOG: u8 = 5;

#[pyclass(frozen, module = "apab_core")]
pub struct Net {
    inner: net::Net,
}

#[pymethods]
impl Net {
    #[new]
    #[pyo3(signature = (io_threads = 1, extra_root_der = None, max_queue_frames = 64, max_queue_bytes = 1 << 20))]
    fn new(io_threads: usize, extra_root_der: Option<&Bound<'_, PyBytes>>, max_queue_frames: usize,
           max_queue_bytes: usize) -> PyResult<Self> {
        let der = extra_root_der.map(|b| b.as_bytes().to_vec());
        let inner = net::Net::new(io_threads, der.as_deref(), max_queue_frames, max_queue_bytes)
            .map_err(PyRuntimeError::new_err)?;
        Ok(Net { inner })
    }

    /// The read end of the wake socket pair (for `loop.add_reader`).
    fn wake_fd(&self) -> i32 {
        self.inner.wake_fd()
    }

    fn open(&self, url: &str) -> PyResult<u64> {
        self.inner.open(url).map_err(PyRuntimeError::new_err)
    }

    fn send(&self, id: u64, text: String) -> bool {
        self.inner.send(id, text)
    }

    #[pyo3(signature = (id, code = 1000, reason = String::new()))]
    fn close(&self, id: u64, code: u16, reason: String) -> bool {
        self.inner.close(id, code, reason)
    }

    /// Tests only: make one actor panic (its connection is then reported closed).
    fn _panic(&self, id: u64) -> bool {
        self.inner.panic_actor(id)
    }

    /// Everything queued, as tuples `(kind, id, a, b)`: `(0, id, None, None)` connected;
    /// `(1, id, text, receipt wall s)` a message; `(2, id, http status, None)` refused;
    /// `(3, id, text, None)` the open failed; `(4, id, (code, reason), error or None)` closed;
    /// `(5, 0, text, level)` a log line.
    #[pyo3(signature = (max = 1 << 20))]
    fn drain<'py>(&self, py: Python<'py>, max: usize) -> PyResult<Bound<'py, PyList>> {
        let events = self.inner.drain(max);
        let out = PyList::empty(py);
        let none = py.None();
        for ev in events {
            let t = match ev {
                net::Event::Connected(id) => (EV_CONNECTED, id, none.clone_ref(py), none.clone_ref(py)).into_pyobject(py)?,
                net::Event::Frame { id, text, rx_s, .. } => {
                    let s = PyString::new(py, text.as_str());
                    (EV_FRAME, id, s, rx_s).into_pyobject(py)?
                }
                net::Event::Refused(id, status) => {
                    (EV_REFUSED, id, status.into_pyobject(py)?.into_any().unbind(), none.clone_ref(py)).into_pyobject(py)?
                }
                net::Event::Failed(id, msg) => {
                    (EV_FAILED, id, PyString::new(py, &msg).into_any().unbind(), none.clone_ref(py)).into_pyobject(py)?
                }
                net::Event::Closed(id, end) => {
                    let cr = PyTuple::new(py, [end.code.into_pyobject(py)?.into_any(), PyString::new(py, &end.reason).into_any()])?;
                    let err = match end.error {
                        Some(e) => PyString::new(py, &e).into_any().unbind(),
                        None => none.clone_ref(py),
                    };
                    (EV_CLOSED, id, cr.into_any().unbind(), err).into_pyobject(py)?
                }
                net::Event::Log(level, msg) => {
                    (EV_LOG, 0u64, PyString::new(py, &msg).into_any().unbind(), level).into_pyobject(py)?
                }
            };
            out.append(t)?;
        }
        Ok(out)
    }

    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let s = self.inner.stats();
        let d = PyDict::new(py);
        d.set_item("io_threads", s.io_threads)?;
        d.set_item("frames_read", s.frames_read)?;
        d.set_item("bytes_read", s.bytes_read)?;
        d.set_item("queued_frames", s.queued_frames)?;
        d.set_item("queued_bytes", s.queued_bytes)?;
        d.set_item("queue_high_frames", s.hw_frames)?;
        d.set_item("queue_high_bytes", s.hw_bytes)?;
        d.set_item("panics", s.panics)?;
        d.set_item("open", s.open)?;
        d.set_item("opened", s.opened)?;
        d.set_item("ended", s.ended)?;
        d.set_item("shut_down", self.inner.is_shut_down())?;
        Ok(d)
    }

    /// Stop every actor and the I/O threads (the interpreter lock is released meanwhile).
    fn shutdown(&self, py: Python<'_>) {
        py.detach(|| self.inner.shutdown());
    }
}

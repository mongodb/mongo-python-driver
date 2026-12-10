use crate::raise_driver_error;
use pyo3::prelude::*;
use std::sync::Arc;

/// A synchronous client session: a MongoDB logical session for causal
/// consistency, transactions, and operation pinning.
///
/// The ClientSession is not Clone; it lives behind an Arc<tokio Mutex>
/// so a session can be locked per operation. Cursor iteration with a
/// session locks the same mutex per batch, so a session cannot be used
/// for anything else while a batch is being drained.
#[pyclass]
pub(crate) struct SyncSession {
    pub(crate) session: Arc<tokio::sync::Mutex<mongodb::ClientSession>>,
}

impl SyncSession {
    pub(crate) fn new(session: mongodb::ClientSession) -> Self {
        SyncSession {
            session: Arc::new(tokio::sync::Mutex::new(session)),
        }
    }
}

#[pymethods]
impl SyncSession {
    /// Start a transaction on this session.
    fn start_transaction<'py>(
        &self,
        py: Python<'py>,
        options: Option<&[u8]>,
    ) -> PyResult<()> {
        let options = crate::options_from_bytes::<mongodb::options::TransactionOptions>(options)?;
        let rt = crate::runtime()?;
        let session = self.session.clone();
        py.detach(move || {
            rt.block_on(async move {
                let mut guard = session.lock().await;
                let mut action = guard.start_transaction();
                if let Some(options) = options {
                    action = action.with_options(options);
                }
                action.await.map_err(raise_driver_error)
            })
        })
    }

    /// Commit the active transaction.
    fn commit_transaction<'py>(&self, py: Python<'py>) -> PyResult<()> {
        let rt = crate::runtime()?;
        let session = self.session.clone();
        py.detach(move || {
            rt.block_on(async move {
                let mut guard = session.lock().await;
                guard.commit_transaction().await.map_err(raise_driver_error)
            })
        })
    }

    /// Abort the active transaction.
    fn abort_transaction<'py>(&self, py: Python<'py>) -> PyResult<()> {
        let rt = crate::runtime()?;
        let session = self.session.clone();
        py.detach(move || {
            rt.block_on(async move {
                let mut guard = session.lock().await;
                guard.abort_transaction().await.map_err(raise_driver_error)
            })
        })
    }
}

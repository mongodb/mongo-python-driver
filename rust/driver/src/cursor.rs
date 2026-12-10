use crate::raise_driver_error;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::sync::Arc;

/// A synchronous server cursor.
///
/// Two variants:
/// - Plain: the Rust driver's Cursor, drained with advance/current.
/// - Sessioned: a SessionCursor plus the session it was created with.
///   Each batch locks that session (its stream takes &mut ClientSession),
///   so a session cannot run other operations while a batch drains.
///
/// Dropping the inner cursor kills it server-side (the driver spawns the
/// kill in RawBatchCursor::drop).
#[pyclass]
pub(crate) struct SyncCursor {
    inner: Arc<tokio::sync::Mutex<Option<CursorInner>>>,
}

enum CursorInner {
    Plain(mongodb::Cursor<bson::RawDocumentBuf>),
    Sessioned(
        mongodb::SessionCursor<bson::RawDocumentBuf>,
        Arc<tokio::sync::Mutex<mongodb::ClientSession>>,
    ),
}

impl SyncCursor {
    pub(crate) fn new(cursor: mongodb::Cursor<bson::RawDocumentBuf>) -> Self {
        SyncCursor {
            inner: Arc::new(tokio::sync::Mutex::new(Some(CursorInner::Plain(cursor)))),
        }
    }

    pub(crate) fn new_sessioned(
        cursor: mongodb::SessionCursor<bson::RawDocumentBuf>,
        session: Arc<tokio::sync::Mutex<mongodb::ClientSession>>,
    ) -> Self {
        SyncCursor {
            inner: Arc::new(tokio::sync::Mutex::new(Some(CursorInner::Sessioned(
                cursor, session,
            )))),
        }
    }
}

#[pymethods]
impl SyncCursor {
    /// Drain up to `max_docs` documents, returning (concatenated BSON
    /// bytes, exhausted).
    fn next_batch<'py>(
        &self,
        py: Python<'py>,
        max_docs: usize,
    ) -> PyResult<(Bound<'py, PyBytes>, bool)> {
        use futures::TryStreamExt;

        let rt = crate::runtime()?;
        let inner = self.inner.clone();
        let (buf, done) = py.detach(move || {
            rt.block_on(async move {
                let mut guard = inner.lock().await;
                let Some(cursor) = guard.as_mut() else {
                    return Ok::<_, PyErr>((Vec::new(), true));
                };
                let mut buf: Vec<u8> = Vec::new();
                let mut done = false;
                match cursor {
                    CursorInner::Plain(cursor) => {
                        for _ in 0..max_docs {
                            match cursor.advance().await {
                                Ok(true) => buf.extend_from_slice(cursor.current().as_bytes()),
                                Ok(false) => {
                                    done = true;
                                    break;
                                }
                                Err(e) => return Err(raise_driver_error(e)),
                            }
                        }
                    }
                    CursorInner::Sessioned(cursor, session) => {
                        let mut session_guard = session.lock().await;
                        let mut stream = cursor.stream(&mut *session_guard);
                        for _ in 0..max_docs {
                            match stream.try_next().await {
                                Ok(Some(doc)) => buf.extend_from_slice(doc.as_bytes()),
                                Ok(None) => {
                                    done = true;
                                    break;
                                }
                                Err(e) => return Err(raise_driver_error(e)),
                            }
                        }
                    }
                }
                Ok((buf, done))
            })
        })?;
        Ok((PyBytes::new(py, &buf), done))
    }

    /// Kill the cursor server-side by dropping it.
    fn close<'py>(&self, py: Python<'py>) -> PyResult<()> {
        let rt = crate::runtime()?;
        let inner = self.inner.clone();
        py.detach(move || {
            rt.block_on(async move {
                let mut guard = inner.lock().await;
                *guard = None;
            })
        });
        Ok(())
    }
}

use crate::raise_driver_error;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::sync::Arc;

use mongodb::raw_batch_cursor::RawBatch;

/// A partially-consumed raw reply: the batch plus the index of the next
/// undrained document. Batch boundaries are binding-internal — the reply
/// is held across `next_batch` calls until fully consumed, so the
/// per-call doc cap never drops documents.
pub(crate) type BatchBuffer = Option<(RawBatch, usize)>;

/// Drain up to `max_docs` documents into one contiguous buffer from a
/// raw-batch stream, resuming any partially-consumed batch.
///
/// The raw reply is the ONLY copy of the batch (no per-document
/// materialization inside the crate): each document's bytes are extended
/// into the output from the borrowed reply slice. Exhaustion is
/// discovered when the stream yields `None`, which happens without a
/// network round trip once the last getMore marked the cursor exhausted.
pub(crate) async fn drain_raw_batches<S>(
    cursor: &mut S,
    buffered: &mut BatchBuffer,
    max_docs: usize,
) -> PyResult<(Vec<u8>, bool)>
where
    S: futures::Stream<Item = mongodb::error::Result<RawBatch>> + Unpin,
{
    use futures::StreamExt;

    let mut buf: Vec<u8> = Vec::new();
    let mut docs = 0usize;
    loop {
        if let Some((batch, offset)) = buffered {
            let arr = batch.doc_slices().map_err(raise_driver_error)?;
            for (i, elem) in arr.into_iter().enumerate().skip(*offset) {
                if docs == max_docs {
                    // Mid-batch cap: keep the reply and resume here.
                    *offset = i;
                    return Ok((buf, false));
                }
                let raw = elem.map_err(crate::to_pyerr)?;
                let doc = match raw.as_document() {
                    Some(doc) => doc,
                    None => {
                        return Err(crate::to_pyerr(
                            "cursor batch element is not a document",
                        ))
                    }
                };
                buf.extend_from_slice(doc.as_bytes());
                docs += 1;
                *offset = i + 1;
            }
            *buffered = None;
            if docs == max_docs {
                // Hit the cap at a batch boundary: do not eagerly poll
                // the next getMore.
                return Ok((buf, false));
            }
        }
        match cursor.next().await {
            Some(Ok(batch)) => *buffered = Some((batch, 0)),
            Some(Err(e)) => return Err(raise_driver_error(e)),
            None => return Ok((buf, true)),
        }
    }
}

/// A synchronous server cursor.
///
/// Two variants:
/// - Plain: the Rust driver's RawBatchCursor, drained one server reply
///   (batch) at a time through `drain_raw_batches`.
/// - Sessioned: a SessionRawBatchCursor plus the session it was created
///   with. Each batch locks that session (its stream takes &mut
///   ClientSession), so a session cannot run other operations while a
///   batch drains.
///
/// Dropping the inner cursor kills it server-side (the driver spawns the
/// kill in RawBatchCursor::drop).
#[pyclass]
pub(crate) struct SyncCursor {
    inner: Arc<tokio::sync::Mutex<Option<CursorInner>>>,
}

enum CursorInner {
    Plain(mongodb::raw_batch_cursor::RawBatchCursor, BatchBuffer),
    Sessioned(
        mongodb::raw_batch_cursor::SessionRawBatchCursor,
        Arc<tokio::sync::Mutex<mongodb::ClientSession>>,
        BatchBuffer,
    ),
}

impl SyncCursor {
    pub(crate) fn new(cursor: mongodb::raw_batch_cursor::RawBatchCursor) -> Self {
        SyncCursor {
            inner: Arc::new(tokio::sync::Mutex::new(Some(CursorInner::Plain(
                cursor, None,
            )))),
        }
    }

    pub(crate) fn new_sessioned(
        cursor: mongodb::raw_batch_cursor::SessionRawBatchCursor,
        session: Arc<tokio::sync::Mutex<mongodb::ClientSession>>,
    ) -> Self {
        SyncCursor {
            inner: Arc::new(tokio::sync::Mutex::new(Some(CursorInner::Sessioned(
                cursor, session, None,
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
        let rt = crate::runtime()?;
        let inner = self.inner.clone();
        let (buf, done) = py.detach(move || {
            rt.block_on(async move {
                let mut guard = inner.lock().await;
                let Some(cursor) = guard.as_mut() else {
                    return Ok::<_, PyErr>((Vec::new(), true));
                };
                match cursor {
                    CursorInner::Plain(cursor, buffered) => {
                        drain_raw_batches(cursor, buffered, max_docs).await
                    }
                    CursorInner::Sessioned(cursor, session, buffered) => {
                        let mut session_guard = session.lock().await;
                        let mut stream = cursor.stream(&mut *session_guard);
                        drain_raw_batches(&mut stream, buffered, max_docs).await
                    }
                }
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

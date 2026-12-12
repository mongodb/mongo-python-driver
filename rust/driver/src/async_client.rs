//! Async client surface: the sync surface's methods as awaitables,
//! bridged from asyncio through pyo3-async-runtimes' generic runtime
//! adapter over the crate's global (fork-aware) tokio runtime.

use std::future::Future;
use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;

use crate::{doc_from_bytes, doc_to_bytes, raise_driver_error, runtime, split_bson_stream, stream_docs, to_pyerr};

tokio::task_local! {
    static TASK_LOCALS: std::cell::OnceCell<pyo3_async_runtimes::TaskLocals>;
}

/// Adapter binding pyo3-async-runtimes to the global fork-aware runtime.
struct RDriverTokioRuntime;

impl pyo3_async_runtimes::generic::Runtime for RDriverTokioRuntime {
    type JoinError = tokio::task::JoinError;
    type JoinHandle = tokio::task::JoinHandle<()>;

    fn spawn<F>(fut: F) -> Self::JoinHandle
    where
        F: Future<Output = ()> + Send + 'static,
    {
        // spike: panic is unreachable in practice — the runtime exists
        // from the first client construction and rebuilds fork-aware.
        match runtime() {
            Ok(rt) => rt.spawn(fut),
            Err(e) => panic!("tokio runtime unavailable: {e}"),
        }
    }

    fn spawn_blocking<F>(f: F) -> Self::JoinHandle
    where
        F: FnOnce() + Send + 'static,
    {
        match runtime() {
            Ok(rt) => rt.spawn_blocking(f),
            Err(e) => panic!("tokio runtime unavailable: {e}"),
        }
    }
}

impl pyo3_async_runtimes::generic::ContextExt for RDriverTokioRuntime {
    fn scope<F, R>(
        locals: pyo3_async_runtimes::TaskLocals,
        fut: F,
    ) -> std::pin::Pin<Box<dyn Future<Output = R> + Send>>
    where
        F: Future<Output = R> + Send + 'static,
    {
        let cell = std::cell::OnceCell::new();
        cell.set(locals).unwrap();
        Box::pin(TASK_LOCALS.scope(cell, fut))
    }

    fn get_task_locals() -> Option<pyo3_async_runtimes::TaskLocals> {
        TASK_LOCALS
            .try_with(|c| c.get().map(|locals| locals.clone()))
            .unwrap_or_default()
    }
}

/// Bridge a Rust future to a Python awaitable on the global runtime.
pub(crate) fn future_into_py<F, T>(py: Python<'_>, fut: F) -> PyResult<Bound<'_, PyAny>>
where
    F: Future<Output = PyResult<T>> + Send + 'static,
    T: for<'py> IntoPyObject<'py> + Send + 'static,
{
    let locals = pyo3_async_runtimes::generic::get_current_locals::<RDriverTokioRuntime>(py)?;
    pyo3_async_runtimes::generic::future_into_py_with_locals::<RDriverTokioRuntime, F, T>(
        py, locals, fut,
    )
}

/// A lazily-materialized ClientSession: pymongo hands session objects
/// out synchronously, but the Rust driver's start_session is an await.
#[derive(Clone)]
pub(crate) struct LazySession {
    client: mongodb::Client,
    options: Option<mongodb::options::SessionOptions>,
    session: Arc<tokio::sync::Mutex<Option<mongodb::ClientSession>>>,
}

impl LazySession {
    pub(crate) fn new(
        client: mongodb::Client,
        options: Option<mongodb::options::SessionOptions>,
    ) -> Self {
        LazySession {
            client,
            options,
            session: Arc::new(tokio::sync::Mutex::new(None)),
        }
    }

    /// Lock the session, starting it if this is the first use. The guard
    /// must be held across the driver call that uses the session.
    async fn lock(
        &self,
    ) -> PyResult<tokio::sync::MappedMutexGuard<'_, mongodb::ClientSession>> {
        let mut guard = self.session.lock().await;
        if guard.is_none() {
            let mut action = self.client.start_session();
            if let Some(options) = &self.options {
                action = action.with_options(options.clone());
            }
            let session = action.await.map_err(raise_driver_error)?;
            *guard = Some(session);
        }
        Ok(tokio::sync::MutexGuard::map(guard, |opt| {
            opt.as_mut().unwrap()
        }))
    }
}

#[pyclass]
pub(crate) struct AsyncClient {
    inner: mongodb::Client,
}

#[pymethods]
impl AsyncClient {
    #[new]
    fn new(py: Python<'_>, uri: &str) -> PyResult<Self> {
        // spike: block_on on the asyncio thread, one time at
        // construction — matches upstream's sync constructor behavior
        // (pymongo's AsyncMongoClient constructor does not await).
        let rt = runtime()?;
        let uri = uri.to_string();
        let client = py.detach(move || {
            rt.block_on(async move { mongodb::Client::with_uri_str(&uri).await })
                .map_err(to_pyerr)
        })?;
        Ok(AsyncClient { inner: client })
    }

    fn start_session<'py>(
        &self,
        _py: Python<'_>,
        options: Option<Vec<u8>>,
    ) -> PyResult<AsyncSession> {
        let options = crate::options_from_bytes::<mongodb::options::SessionOptions>(
            options.as_deref(),
        )?;
        // The Rust ClientSession start is an await; the pymongo API hands
        // the session out synchronously, so the session materializes on
        // first use.
        Ok(AsyncSession {
            lazy: LazySession::new(self.inner.clone(), options),
        })
    }

    fn run_command<'py>(
        &self,
        py: Python<'py>,
        db: String,
        command: Vec<u8>,
        session: Option<&AsyncSession>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let sess = session.map(|s| s.lazy.clone());
        future_into_py(py, async move {
            // Raw request side: the Vec moves straight into the crate's
            // RawDocumentBuf (zero-copy) — no Document decode, and
            // run_raw_command passes the bytes through without the
            // re-serialize run_command(Document) does
            // (the C's equivalent is mongo-c-driver PR 2620; the raw-command
        // API itself is RUST-2555 / mongo-rust-driver #1894, v3.11.0).
            let doc = bson::RawDocumentBuf::from_bytes(command).map_err(to_pyerr)?;
            let database = inner.database(&db);
            let out = match &sess {
                Some(s) => {
                    let mut guard = s.lock().await?;
                    database
                        .run_raw_command(doc)
                        .session(&mut *guard)
                        .as_raw()
                        .await
                        .map_err(raise_driver_error)?
                }
                None => database
                    .run_raw_command(doc)
                    .as_raw()
                    .await
                    .map_err(raise_driver_error)?,
            };
            // Raw reply: skip the Document decode and re-encode.
            Ok(out.into_bytes())
        })
    }

    fn insert_one<'py>(
        &self,
        py: Python<'py>,
        db: String,
        coll: String,
        document: Vec<u8>,
        session: Option<&AsyncSession>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let doc = bson::RawDocumentBuf::from_bytes(document).map_err(to_pyerr)?;
        let sess = session.map(|s| s.lazy.clone());
        future_into_py(py, async move {
            // RawDocumentBuf passthrough: no decode/re-encode of the
            // document body (the large-document insert benchmark).
            let collection = inner.database(&db).collection::<bson::RawDocumentBuf>(&coll);
            let reply = match &sess {
                Some(s) => {
                    let mut guard = s.lock().await?;
                    collection
                        .insert_one(&doc)
                        .session(&mut *guard)
                        .await
                        .map_err(raise_driver_error)?
                        .inserted_id
                }
                None => collection
                    .insert_one(&doc)
                    .await
                    .map_err(raise_driver_error)?
                    .inserted_id,
            };
            doc_to_bytes(bson::doc! {"inserted_id": reply})
        })
    }

    fn insert_many_raw<'py>(
        &self,
        py: Python<'py>,
        db: String,
        coll: String,
        documents: PyBackedBytes,
        session: Option<&AsyncSession>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let sess = session.map(|s| s.lazy.clone());
        future_into_py(py, async move {
            // Zero-copy ingest: borrowed views over the caller's stream
            // (kept alive by the PyBackedBytes handle owned by this
            // future); the crate's eager conversion is the only remaining
            // copy. The buffer handle is owned by the future itself, so
            // the views' borrow is covered for the whole operation,
            // session-lock await included.
            let docs = stream_docs(&documents)?;
            let collection = inner.database(&db).collection::<&bson::RawDocument>(&coll);
            let result = match &sess {
                Some(s) => {
                    let mut guard = s.lock().await?;
                    collection
                        .insert_many(docs)
                        .session(&mut *guard)
                        .await
                        .map_err(raise_driver_error)?
                }
                None => collection
                    .insert_many(docs)
                    .await
                    .map_err(raise_driver_error)?,
            };
            let mut sorted: Vec<(usize, bson::Bson)> = result.inserted_ids.into_iter().collect();
            sorted.sort_by_key(|(k, _)| *k);
            let ids: Vec<bson::Bson> = sorted
                .into_iter()
                .map(|(idx, id)| bson::Bson::Document(bson::doc! {"index": idx as i64, "id": id}))
                .collect();
            doc_to_bytes(bson::doc! {"inserted_ids": ids})
        })
    }

    fn find_one<'py>(
        &self,
        py: Python<'py>,
        db: String,
        coll: String,
        filter: Vec<u8>,
        options: Vec<u8>,
        session: Option<&AsyncSession>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let sess = session.map(|s| s.lazy.clone());
        future_into_py(py, async move {
            let filter = doc_from_bytes(&filter)?;
            let find_options = if options.is_empty() {
                mongodb::options::FindOneOptions::default()
            } else {
                bson::from_document::<mongodb::options::FindOneOptions>(doc_from_bytes(&options)?)
                    .map_err(to_pyerr)?
            };
            let collection = inner.database(&db).collection::<bson::RawDocumentBuf>(&coll);
            let raw = match &sess {
                Some(s) => {
                    let mut guard = s.lock().await?;
                    collection
                        .find_one(filter)
                        .with_options(find_options)
                        .session(&mut *guard)
                        .await
                        .map_err(raise_driver_error)?
                }
                None => collection
                    .find_one(filter)
                    .with_options(find_options)
                    .await
                    .map_err(raise_driver_error)?,
            };
            Ok::<_, PyErr>(raw.map(|r| r.into_bytes()))
        })
    }

    /// Returns an AsyncCursor whose underlying driver cursor materializes
    /// on first use (Python hands the cursor out synchronously, like
    /// AsyncMongoClient.find).
    fn find(
        &self,
        _py: Python<'_>,
        db: String,
        coll: String,
        filter: Vec<u8>,
        options: Vec<u8>,
        session: Option<&AsyncSession>,
    ) -> PyResult<AsyncCursor> {
        let filter = doc_from_bytes(&filter)?;
        let find_options = if options.is_empty() {
            mongodb::options::FindOptions::default()
        } else {
            bson::from_document::<mongodb::options::FindOptions>(doc_from_bytes(&options)?)
                .map_err(to_pyerr)?
        };
        Ok(AsyncCursor::find_pending(
            self.inner.clone(),
            db,
            coll,
            Some(filter),
            Some(find_options),
            None,
            session.map(|s| s.lazy.clone()),
        ))
    }

    fn update<'py>(
        &self,
        py: Python<'py>,
        db: String,
        coll: String,
        filter: Vec<u8>,
        update: Vec<u8>,
        many: bool,
        upsert: bool,
        session: Option<&AsyncSession>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let filter_doc = doc_from_bytes(&filter)?;
        let update_doc = doc_from_bytes(&update)?;
        let sess = session.map(|s| s.lazy.clone());
        future_into_py(py, async move {
            let modifications = crate::update_modifications(update_doc)?;
            let collection = inner.database(&db).collection::<bson::Document>(&coll);
            let result = match &sess {
                Some(s) => {
                    let mut guard = s.lock().await?;
                    let result = if many {
                        collection
                            .update_many(filter_doc.clone(), modifications.clone())
                            .upsert(upsert)
                            .session(&mut *guard)
                            .await
                    } else {
                        collection
                            .update_one(filter_doc.clone(), modifications.clone())
                            .upsert(upsert)
                            .session(&mut *guard)
                            .await
                    };
                    result.map_err(raise_driver_error)?
                }
                None => {
                    let result = if many {
                        collection
                            .update_many(filter_doc.clone(), modifications.clone())
                            .upsert(upsert)
                            .await
                    } else {
                        collection
                            .update_one(filter_doc.clone(), modifications.clone())
                            .upsert(upsert)
                            .await
                    };
                    result.map_err(raise_driver_error)?
                }
            };
            doc_to_bytes(crate::update_result_doc(result))
        })
    }

    fn replace_one<'py>(
        &self,
        py: Python<'py>,
        db: String,
        coll: String,
        filter: Vec<u8>,
        replacement: Vec<u8>,
        upsert: bool,
        session: Option<&AsyncSession>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let filter_doc = doc_from_bytes(&filter)?;
        let replacement_doc = doc_from_bytes(&replacement)?;
        let sess = session.map(|s| s.lazy.clone());
        future_into_py(py, async move {
            let collection = inner.database(&db).collection::<bson::Document>(&coll);
            let result = match &sess {
                Some(s) => {
                    let mut guard = s.lock().await?;
                    collection
                        .replace_one(filter_doc.clone(), &replacement_doc)
                        .upsert(upsert)
                        .session(&mut *guard)
                        .await
                        .map_err(raise_driver_error)?
                }
                None => collection
                    .replace_one(filter_doc.clone(), &replacement_doc)
                    .upsert(upsert)
                    .await
                    .map_err(raise_driver_error)?,
            };
            doc_to_bytes(crate::update_result_doc(result))
        })
    }

    fn delete<'py>(
        &self,
        py: Python<'py>,
        db: String,
        coll: String,
        filter: Vec<u8>,
        many: bool,
        session: Option<&AsyncSession>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let filter_doc = doc_from_bytes(&filter)?;
        let sess = session.map(|s| s.lazy.clone());
        future_into_py(py, async move {
            let collection = inner.database(&db).collection::<bson::Document>(&coll);
            let result = match &sess {
                Some(s) => {
                    let mut guard = s.lock().await?;
                    if many {
                        collection
                            .delete_many(filter_doc.clone())
                            .session(&mut *guard)
                            .await
                            .map_err(raise_driver_error)?
                    } else {
                        collection
                            .delete_one(filter_doc.clone())
                            .session(&mut *guard)
                            .await
                            .map_err(raise_driver_error)?
                    }
                }
                None => {
                    if many {
                        collection
                            .delete_many(filter_doc.clone())
                            .await
                            .map_err(raise_driver_error)?
                    } else {
                        collection
                            .delete_one(filter_doc.clone())
                            .await
                            .map_err(raise_driver_error)?
                    }
                }
            };
            doc_to_bytes(bson::doc! {"n": result.deleted_count as i64})
        })
    }

    /// Returns an AsyncCursor whose underlying driver cursor materializes
    /// on first use (Python hands the cursor out synchronously).
    fn aggregate(
        &self,
        _py: Python<'_>,
        db: String,
        coll: String,
        pipeline: Vec<u8>,
        options: Vec<u8>,
        session: Option<&AsyncSession>,
    ) -> PyResult<AsyncCursor> {
        let stages = split_bson_stream(&pipeline)?;
        let stage_docs: Vec<bson::Document> = stages
            .into_iter()
            .map(|raw| bson::Document::try_from(raw).map_err(to_pyerr))
            .collect::<PyResult<Vec<_>>>()?;
        let opts_doc = if options.is_empty() {
            bson::Document::new()
        } else {
            doc_from_bytes(&options)?
        };
        let batch_size = opts_doc.get_i64("batchSize").ok().map(|b| b as u32);
        Ok(AsyncCursor::find_pending(
            self.inner.clone(),
            db,
            coll,
            None,
            None,
            Some((stage_docs, batch_size)),
            session.map(|s| s.lazy.clone()),
        ))
    }

    /// Client-level bulk write: one client-bulkWrite command over the
    /// whole model stream (same model shape as SyncClient::bulk_write).
    fn bulk_write<'py>(
        &self,
        py: Python<'py>,
        models: Vec<u8>,
        ordered: bool,
        session: Option<&AsyncSession>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let raw_models = split_bson_stream(&models)?;
        let inner = self.inner.clone();
        let sess = session.map(|s| s.lazy.clone());
        future_into_py(py, async move {
            let parsed = crate::parse_bulk_models(raw_models)?;
            let action = inner.bulk_write(parsed).ordered(ordered).verbose_results();
            let result = match &sess {
                Some(s) => {
                    let mut guard = s.lock().await?;
                    action
                        .session(&mut *guard)
                        .await
                        .map_err(raise_driver_error)?
                }
                None => action.await.map_err(raise_driver_error)?,
            };
            doc_to_bytes(crate::bulk_result_doc(result))
        })
    }

    fn count_documents<'py>(
        &self,
        py: Python<'py>,
        db: String,
        coll: String,
        filter: Vec<u8>,
        session: Option<&AsyncSession>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let filter_doc = doc_from_bytes(&filter)?;
        let sess = session.map(|s| s.lazy.clone());
        future_into_py(py, async move {
            let collection = inner.database(&db).collection::<bson::Document>(&coll);
            let count = match &sess {
                Some(s) => {
                    let mut guard = s.lock().await?;
                    collection
                        .count_documents(filter_doc.clone())
                        .session(&mut *guard)
                        .await
                        .map_err(raise_driver_error)?
                }
                None => collection
                    .count_documents(filter_doc.clone())
                    .await
                    .map_err(raise_driver_error)?,
            };
            doc_to_bytes(bson::doc! {"n": count as i64})
        })
    }

    fn distinct<'py>(
        &self,
        py: Python<'py>,
        db: String,
        coll: String,
        field: String,
        filter: Vec<u8>,
        session: Option<&AsyncSession>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let filter_doc = doc_from_bytes(&filter)?;
        let sess = session.map(|s| s.lazy.clone());
        future_into_py(py, async move {
            let collection = inner.database(&db).collection::<bson::Document>(&coll);
            let values = match &sess {
                Some(s) => {
                    let mut guard = s.lock().await?;
                    collection
                        .distinct(&field, filter_doc.clone())
                        .session(&mut *guard)
                        .await
                        .map_err(raise_driver_error)?
                }
                None => collection
                    .distinct(&field, filter_doc.clone())
                    .await
                    .map_err(raise_driver_error)?,
            };
            doc_to_bytes(bson::doc! {"values": values})
        })
    }

    fn drop_database<'py>(&self, py: Python<'py>, db: String) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner
                .database(&db)
                .drop()
                .await
                .map_err(raise_driver_error)
        })
    }

    fn drop_collection<'py>(
        &self,
        py: Python<'py>,
        db: String,
        coll: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            inner
                .database(&db)
                .collection::<bson::Document>(&coll)
                .drop()
                .await
                .map_err(raise_driver_error)
        })
    }
}

enum CursorInner {
    Plain(mongodb::Cursor<bson::RawDocumentBuf>),
    Sessioned(mongodb::SessionCursor<bson::RawDocumentBuf>, LazySession),
}

/// A pending find/aggregate whose cursor materializes on first use: the
/// driver's find returns the first batch eagerly, so Python's find()
/// hands out the AsyncCursor and the first next_batch runs the command.
enum CursorState {
    Pending {
        client: mongodb::Client,
        db: String,
        coll: String,
        pipeline: Option<Vec<bson::Document>>,
        batch_size: Option<u32>,
        filter: Option<bson::Document>,
        find_options: Option<mongodb::options::FindOptions>,
        session: Option<LazySession>,
    },
    Ready(Option<CursorInner>),
}

#[pyclass]
pub(crate) struct AsyncCursor {
    state: Arc<tokio::sync::Mutex<CursorState>>,
}

impl AsyncCursor {
    /// Build a pending cursor: exactly one of (filter, find_options) or
    /// (pipeline, batch_size) is set.
    pub(crate) fn find_pending(
        client: mongodb::Client,
        db: String,
        coll: String,
        filter: Option<bson::Document>,
        find_options: Option<mongodb::options::FindOptions>,
        aggregate: Option<(Vec<bson::Document>, Option<u32>)>,
        session: Option<LazySession>,
    ) -> Self {
        let (pipeline, batch_size) = aggregate.map_or((None, None), |(p, b)| (Some(p), b));
        AsyncCursor {
            state: Arc::new(tokio::sync::Mutex::new(CursorState::Pending {
                client,
                db,
                coll,
                pipeline,
                batch_size,
                filter,
                find_options,
                session,
            })),
        }
    }
}

impl CursorState {
    fn as_ready_mut(&mut self) -> Option<&mut CursorInner> {
        match self {
            CursorState::Ready(inner) => inner.as_mut(),
            CursorState::Pending { .. } => None,
        }
    }

    /// Materialize the driver cursor if pending. The session, if any, is
    /// locked for the duration of the find/aggregate command.
    ///
    /// On a materialization error the pending payload is RESTORED, so a
    /// later next_batch re-runs the command and surfaces the error
    /// instead of observing a silently exhausted cursor. The cursor is
    /// single-consumer: concurrent next_batch calls on one AsyncCursor
    /// are not supported.
    async fn ready(&mut self) -> PyResult<()> {
        let (
            client,
            db,
            coll,
            pipeline,
            batch_size,
            filter,
            find_options,
            session,
        ) = match self {
            CursorState::Pending {
                client,
                db,
                coll,
                pipeline,
                batch_size,
                filter,
                find_options,
                session,
            } => (
                client.clone(),
                db.clone(),
                coll.clone(),
                pipeline.clone(),
                *batch_size,
                filter.clone(),
                find_options.clone(),
                session.clone(),
            ),
            CursorState::Ready(_) => return Ok(()),
        };

        let collection = client.database(&db).collection::<bson::RawDocumentBuf>(&coll);
        let materialized = if let Some(pipeline) = pipeline {
            let mut agg = collection
                .aggregate(pipeline)
                .with_type::<bson::RawDocumentBuf>();
            if let Some(batch_size) = batch_size {
                agg = agg.batch_size(batch_size);
            }
            match &session {
                Some(s) => {
                    let mut guard = s.lock().await?;
                    CursorInner::Sessioned(
                        agg.session(&mut *guard).await.map_err(raise_driver_error)?,
                        s.clone(),
                    )
                }
                None => CursorInner::Plain(agg.await.map_err(raise_driver_error)?),
            }
        } else {
            let filter = filter.unwrap_or_default();
            let find_options = find_options.unwrap_or_default();
            match &session {
                Some(s) => {
                    let mut guard = s.lock().await?;
                    CursorInner::Sessioned(
                        collection
                            .find(filter)
                            .with_options(find_options)
                            .session(&mut *guard)
                            .await
                            .map_err(raise_driver_error)?,
                        s.clone(),
                    )
                }
                None => CursorInner::Plain(
                    collection
                        .find(filter)
                        .with_options(find_options)
                        .await
                        .map_err(raise_driver_error)?,
                ),
            }
        };

        // The payload is still in place (only cloned above): swap it out
        // only after a successful materialization.
        if matches!(self, CursorState::Pending { .. }) {
            *self = CursorState::Ready(Some(materialized));
        } else {
            // A concurrent close() dropped the cursor mid-materialization.
            drop(materialized);
            *self = CursorState::Ready(None);
        }
        Ok(())
    }
}

#[pymethods]
impl AsyncCursor {
    /// Drain up to `max_docs` documents; resolves to (concatenated BSON
    /// bytes, exhausted).
    fn next_batch<'py>(&self, py: Python<'py>, max_docs: usize) -> PyResult<Bound<'py, PyAny>> {
        use futures::TryStreamExt;

        let inner = self.state.clone();
        future_into_py(py, async move {
            {
                let mut guard = inner.lock().await;
                guard.ready().await?;
            }
            let mut guard = inner.lock().await;
            let Some(cursor) = guard.as_ready_mut() else {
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
                    let mut session_guard = session.lock().await?;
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
    }

    /// Kill the cursor server-side by dropping it.
    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.state.clone();
        future_into_py(py, async move {
            let mut guard = inner.lock().await;
            *guard = CursorState::Ready(None);
            Ok::<_, PyErr>(())
        })
    }
}

#[pyclass]
pub(crate) struct AsyncSession {
    lazy: LazySession,
}

#[pymethods]
impl AsyncSession {
    fn start_transaction<'py>(
        &self,
        py: Python<'py>,
        options: Option<Vec<u8>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let options = crate::options_from_bytes::<mongodb::options::TransactionOptions>(
            options.as_deref(),
        )?;
        let lazy = self.lazy.clone();
        future_into_py(py, async move {
            let mut guard = lazy.lock().await?;
            let mut action = guard.start_transaction();
            if let Some(options) = options {
                action = action.with_options(options);
            }
            action.await.map_err(raise_driver_error)
        })
    }

    fn commit_transaction<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let lazy = self.lazy.clone();
        future_into_py(py, async move {
            let mut guard = lazy.lock().await?;
            guard.commit_transaction().await.map_err(raise_driver_error)
        })
    }

    fn abort_transaction<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let lazy = self.lazy.clone();
        future_into_py(py, async move {
            let mut guard = lazy.lock().await?;
            guard.abort_transaction().await.map_err(raise_driver_error)
        })
    }
}

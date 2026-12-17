use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::PyBytes;
use std::str::FromStr;
use std::sync::{Arc, RwLock};
use tokio::runtime::Runtime;

// Optional: route this extension's Rust allocations (cursor replies,
// drain buffers, the crate's command assembly) through jemalloc. The
// allocator-level lever for the high-task memory caveat: glibc's
// per-worker arenas grow to the churn's high-water and retain freed
// pages; jemalloc bounds per-arena cache and decays dirty pages back.
// Each cdylib statically links its own jemalloc instance, so setting
// this here does not change _rbson's or CPython's allocators.
#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: jemallocator::Jemalloc = jemallocator::Jemalloc;

mod async_client;
mod cursor;
mod session;
mod sync_fast;

use cursor::SyncCursor;
pub(crate) use async_client::{AsyncClient, AsyncCursor, AsyncSession};
use session::SyncSession;

static RUNTIME: RwLock<Option<(u32, Arc<Runtime>)>> = RwLock::new(None);

/// Global tokio runtime, rebuilt when the pid changes (fork).
///
/// spike: the RwLock unwraps are unreachable in practice — the lock is
/// only held across runtime construction and never panics there. A
/// poisoned lock would panic every subsequent call instead of
/// recovering; acceptable for the spike.
fn runtime() -> PyResult<Arc<Runtime>> {
    let pid = std::process::id();
    if let Some((owner, rt)) = RUNTIME.read().unwrap().as_ref() {
        if *owner == pid {
            return Ok(rt.clone());
        }
    }
    let mut guard = RUNTIME.write().unwrap();
    if let Some((owner, rt)) = guard.as_ref() {
        if *owner == pid {
            return Ok(rt.clone());
        }
    }
    let rt = Arc::new(runtime_with_workers().map_err(to_pyerr)?);
    if let Some(old) = guard.take() {
        // A replaced runtime's worker threads do not exist in a forked
        // child; dropping it would block forever, so leak it.
        std::mem::forget(old.1);
    }
    *guard = Some((pid, rt.clone()));
    Ok(rt)
}

/// The global tokio runtime sized by RDRIVER_WORKER_THREADS when set
/// (experiment knob: default is tokio's per-core sizing).
fn runtime_with_workers() -> PyResult<Runtime> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    if let Ok(n) = std::env::var("RDRIVER_WORKER_THREADS") {
        if let Ok(n) = n.trim().parse::<usize>() {
            if n > 0 {
                builder.worker_threads(n);
            }
        }
    }
    builder.enable_all();
    builder.build().map_err(to_pyerr)
}

pub(crate) fn to_pyerr<E: std::fmt::Display>(e: E) -> PyErr {
    pyo3::exceptions::PyRuntimeError::new_err(e.to_string())
}

pyo3::create_exception!(_rdriver, RDriverError, PyException);

/// Raise `RDriverError` with a BSON payload the Python layer decodes into
/// a pymongo exception (code, codeName, message, errorLabels, writeErrors).
fn raise_driver_error(e: mongodb::error::Error) -> PyErr {
    let doc = error_to_doc(&e);
    match bson::to_vec(&doc) {
        Ok(bytes) => RDriverError::new_err(bytes),
        Err(e) => to_pyerr(e),
    }
}

fn error_to_doc(e: &mongodb::error::Error) -> bson::Document {
    use mongodb::error::{ErrorKind, WriteFailure};
    let mut doc = bson::Document::new();
    match &*e.kind {
        ErrorKind::Command(c) => {
            doc.insert("code", c.code);
            if !c.code_name.is_empty() {
                doc.insert("codeName", c.code_name.clone());
            }
            doc.insert("message", c.message.clone());
        }
        ErrorKind::InsertMany(ie) => {
            doc.insert("message", "insertMany error".to_string());
            let mut errors = Vec::new();
            if let Some(write_errors) = &ie.write_errors {
                for we in write_errors {
                    let mut wd = bson::Document::new();
                    wd.insert("index", we.index as i64);
                    wd.insert("code", we.code);
                    wd.insert("errmsg", we.message.clone());
                    errors.push(bson::Bson::Document(wd));
                }
            }
            doc.insert("writeErrors", errors);
            if let Some(wce) = &ie.write_concern_error {
                let mut wd = bson::Document::new();
                wd.insert("code", wce.code);
                wd.insert("errmsg", wce.message.clone());
                doc.insert("writeConcernError", wd);
            }
        }
        ErrorKind::BulkWrite(be) => {
            doc.insert("message", "bulkWrite error".to_string());
            let mut errors = Vec::new();
            for (index, we) in &be.write_errors {
                let mut wd = bson::Document::new();
                wd.insert("index", *index as i64);
                wd.insert("code", we.code);
                wd.insert("errmsg", we.message.clone());
                errors.push(bson::Bson::Document(wd));
            }
            doc.insert("writeErrors", errors);
            let mut wce_docs = Vec::new();
            for wce in &be.write_concern_errors {
                let mut wd = bson::Document::new();
                wd.insert("code", wce.code);
                wd.insert("errmsg", wce.message.clone());
                wce_docs.push(bson::Bson::Document(wd));
            }
            if !wce_docs.is_empty() {
                doc.insert("writeConcernErrors", wce_docs);
            }
        }
        ErrorKind::Write(WriteFailure::WriteError(we)) => {
            doc.insert("code", we.code);
            if let Some(code_name) = &we.code_name {
                doc.insert("codeName", code_name.clone());
            }
            doc.insert("message", we.message.clone());
        }
        ErrorKind::Write(WriteFailure::WriteConcernError(wce)) => {
            doc.insert("code", wce.code);
            if !wce.code_name.is_empty() {
                doc.insert("codeName", wce.code_name.clone());
            }
            doc.insert("message", wce.message.clone());
        }
        ErrorKind::ServerSelection { message, .. } => {
            doc.insert("type", "ServerSelection".to_string());
            doc.insert("message", message.clone());
        }
        ErrorKind::Io(ioe) => {
            doc.insert("type", "Io".to_string());
            doc.insert("message", ioe.to_string());
        }
        ErrorKind::ConnectionPoolCleared { message, .. } => {
            doc.insert("type", "ConnectionPoolCleared".to_string());
            doc.insert("message", message.clone());
        }
        other => {
            doc.insert("message", other.to_string());
        }
    }
    let labels: Vec<bson::Bson> = e.labels().iter().map(|l| l.as_str().into()).collect();
    if !labels.is_empty() {
        doc.insert("errorLabels", labels);
    }
    doc
}

/// Split a stream of concatenated BSON documents (each length-prefixed)
/// into owned raw documents.
pub(crate) fn split_bson_stream(buf: &[u8]) -> PyResult<Vec<bson::RawDocumentBuf>> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < buf.len() {
        if buf.len() - pos < 5 {
            return Err(to_pyerr(format!(
                "truncated BSON document at offset {pos}"
            )));
        }
        let size = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
        if size < 5 || pos + size > buf.len() {
            return Err(to_pyerr(format!(
                "invalid BSON document length {size} at offset {pos}"
            )));
        }
        out.push(
            bson::RawDocumentBuf::from_bytes(buf[pos..pos + size].to_vec()).map_err(to_pyerr)?,
        );
        pos += size;
    }
    Ok(out)
}

/// Walks a length-prefixed BSON document stream WITHOUT copying: each
/// yielded `RawDocument` is a borrowed view into `buf`. For insert_many
/// this halves the ingest copies — the crate's eager
/// `to_raw_document_buf` conversion (a single memcpy per document) is
/// then the only copy, where the v1 path copied every document once
/// here (`to_vec`) and once again in the crate. The views borrow the
/// buffer for as long as the caller's future owns its `PyBackedBytes`
/// handle; the crate materializes its owned documents eagerly at
/// `insert_many()` call time (the session-lock await may precede that,
/// which is covered by the future owning the handle). Note the async
/// caller's malformed-stream errors surface at await time rather than
/// at call time.
pub(crate) fn stream_docs(buf: &[u8]) -> PyResult<Vec<&bson::RawDocument>> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < buf.len() {
        if buf.len() - pos < 5 {
            return Err(to_pyerr(format!(
                "truncated BSON document at offset {pos}"
            )));
        }
        let size = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
        if size < 5 || pos + size > buf.len() {
            return Err(to_pyerr(format!(
                "invalid BSON document length {size} at offset {pos}"
            )));
        }
        out.push(bson::RawDocument::from_bytes(&buf[pos..pos + size]).map_err(to_pyerr)?);
        pos += size;
    }
    Ok(out)
}

pub(crate) fn doc_from_bytes(buf: &[u8]) -> PyResult<bson::Document> {
    let raw = bson::RawDocumentBuf::from_bytes(buf.to_vec()).map_err(to_pyerr)?;
    bson::Document::try_from(raw).map_err(to_pyerr)
}

fn doc_to_bytes(doc: bson::Document) -> PyResult<Vec<u8>> {
    bson::to_vec(&doc).map_err(to_pyerr)
}

/// Interpret an update payload as a single update document or a pipeline
/// of stage documents (all-numeric keys mean the Python side encoded a
/// BSON array of stages).
pub(crate) fn update_modifications(
    update_doc: bson::Document,
) -> PyResult<mongodb::options::UpdateModifications> {
    let is_pipeline = !update_doc.is_empty()
        && update_doc
            .keys()
            .all(|k| !k.is_empty() && k.as_bytes()[0].is_ascii_digit());
    if is_pipeline {
        let stages: Vec<bson::Document> = update_doc
            .values()
            .map(|v| {
                v.as_document()
                    .cloned()
                    .ok_or_else(|| to_pyerr("pipeline stage must be a document"))
            })
            .collect::<PyResult<Vec<_>>>()?;
        Ok(mongodb::options::UpdateModifications::Pipeline(stages))
    } else {
        Ok(mongodb::options::UpdateModifications::Document(update_doc))
    }
}

/// Deserialize options from a BSON payload (None for an empty payload).
pub(crate) fn options_from_bytes<T: serde::de::DeserializeOwned>(
    options: Option<&[u8]>,
) -> PyResult<Option<T>> {
    match options {
        None => Ok(None),
        Some(bytes) if bytes.is_empty() => Ok(None),
        Some(bytes) => {
            let doc = doc_from_bytes(bytes)?;
            Ok(Some(bson::from_document(doc).map_err(to_pyerr)?))
        }
    }
}

/// Deserialize FindOptions from a Python-side options document.
/// The document carries camelCase FindOptions fields directly (projection,
/// sort, skip, limit, batchSize); unknown keys are ignored by serde.
fn find_options_from_doc(options: &bson::Document) -> PyResult<mongodb::options::FindOptions> {
    bson::from_document(options.clone()).map_err(to_pyerr)
}

/// Map the Python-side model documents ({type, ns, document|filter|update|
/// replacement, upsert}) onto the Rust driver's WriteModel list.
pub(crate) fn parse_bulk_models(raw_models: Vec<bson::RawDocumentBuf>) -> PyResult<Vec<mongodb::options::WriteModel>> {
    let mut parsed = Vec::with_capacity(raw_models.len());
    for raw in raw_models {
        let doc = bson::Document::try_from(raw).map_err(to_pyerr)?;
        let ns = doc.get_str("ns").map_err(to_pyerr)?.to_string();
        let namespace = mongodb::Namespace::from_str(&ns).map_err(to_pyerr)?;
        let op_type = doc.get_str("type").map_err(to_pyerr)?;
        let model = match op_type {
            "insert" => mongodb::options::WriteModel::InsertOne(
                mongodb::options::InsertOneModel::builder()
                    .namespace(namespace)
                    .document(doc.get_document("document").map_err(to_pyerr)?.clone())
                    .build(),
            ),
            "update" => {
                let builder = mongodb::options::UpdateOneModel::builder()
                    .namespace(namespace)
                    .filter(doc.get_document("filter").map_err(to_pyerr)?.clone())
                    .update(doc.get_document("update").map_err(to_pyerr)?.clone());
                let builder = builder.upsert(doc.get_bool("upsert").unwrap_or(false));
                mongodb::options::WriteModel::UpdateOne(builder.build())
            }
            "replace" => {
                let builder = mongodb::options::ReplaceOneModel::builder()
                    .namespace(namespace)
                    .filter(doc.get_document("filter").map_err(to_pyerr)?.clone())
                    .replacement(doc.get_document("replacement").map_err(to_pyerr)?.clone());
                let builder = builder.upsert(doc.get_bool("upsert").unwrap_or(false));
                mongodb::options::WriteModel::ReplaceOne(builder.build())
            }
            "delete" => mongodb::options::WriteModel::DeleteOne(
                mongodb::options::DeleteOneModel::builder()
                    .namespace(namespace)
                    .filter(doc.get_document("filter").map_err(to_pyerr)?.clone())
                    .build(),
            ),
            other => return Err(to_pyerr(format!("unknown bulk op type {other}"))),
        };
        parsed.push(model);
    }
    Ok(parsed)
}

/// Shape a VerboseBulkWriteResult into the counts doc pymongo's
/// BulkWriteResult reads (the "upserted" array of {index, _id} entries
/// feeds upserted_ids).
pub(crate) fn bulk_result_doc(
    result: mongodb::results::VerboseBulkWriteResult,
) -> bson::Document {
    let mut upserted: Vec<bson::Bson> = result
        .update_results
        .iter()
        .filter_map(|(index, update)| {
            update
                .upserted_id
                .as_ref()
                .map(|id| {
                    bson::Bson::Document(
                        bson::doc! {"index": *index as i64, "_id": id.clone()},
                    )
                })
        })
        .collect();
    upserted.sort_by_key(|b| match b {
        bson::Bson::Document(d) => d.get_i64("index").unwrap_or_default(),
        _ => 0,
    });
    let summary = result.summary;
    bson::doc! {
        "nInserted": summary.inserted_count,
        "nMatched": summary.matched_count,
        "nModified": summary.modified_count,
        "nRemoved": summary.deleted_count,
        "nUpserted": summary.upserted_count,
        "upserted": upserted,
    }
}

#[pyclass]
pub(crate) struct SyncClient {
    inner: mongodb::Client,
}

/// Build the crate client, attaching the Python command-event dispatcher
/// when one is given (the command-monitoring bridge). No listener = the
/// zero-listener fast path: the crate's handler is never set, so it
/// emits nothing and the crossing costs nothing. The parse's await is
/// where SRV/TXT resolution happens — construction stays eager.
pub(crate) fn client_with_events(
    py: Python<'_>,
    uri: &str,
    event_listener: Option<Bound<'_, PyAny>>,
) -> PyResult<mongodb::Client> {
    use mongodb::event::command::CommandEvent;
    use mongodb::event::EventHandler;
    use mongodb::options::ClientOptions;

    let listener: Option<Py<PyAny>> = event_listener.map(|l| l.unbind());
    let uri = uri.to_string();
    let rt = runtime()?;
    // with_options registers the topology's monitors, so it must run
    // INSIDE the runtime context — the whole construction stays in one
    // block_on (the parse's await is where SRV/TXT resolution happens;
    // construction stays eager).
    py.detach(move || {
        rt.block_on(async move {
            let mut options = ClientOptions::parse(uri.as_str()).await.map_err(to_pyerr)?;
            if let Some(listener) = listener {
                options.command_event_handler =
                    Some(EventHandler::callback(move |ev: CommandEvent| {
                        // One crossing per event: serialize the crate's
                        // event (camelCase serde; a failure as its
                        // string) to BSON and call the dispatcher once —
                        // it decodes, builds the standard
                        // Command{Started,Succeeded,Failed}Events, and
                        // fans out under the swallow-and-log contract.
                        // The crate fires this on the op's thread (a
                        // runtime worker or the detached sync caller),
                        // so the GIL is acquired here (pyo3 0.29's
                        // Python::attach).
                        let bytes = match bson::to_vec(&ev) {
                            Ok(bytes) => bytes,
                            Err(e) => {
                                eprintln!("_rdriver: failed to serialize a command event: {e}");
                                return;
                            }
                        };
                        Python::attach(|py| {
                            if let Err(e) = listener.bind(py).call1((bytes,)) {
                                eprintln!("_rdriver: command-event dispatcher raised: {e}");
                            }
                        });
                    }));
            }
            mongodb::Client::with_options(options).map_err(to_pyerr)
        })
    })
}

#[pymethods]
impl SyncClient {
    #[new]
    #[pyo3(signature = (uri, event_listener=None))]
    fn new(py: Python<'_>, uri: &str, event_listener: Option<Bound<'_, PyAny>>) -> PyResult<Self> {
        let client = client_with_events(py, uri, event_listener)?;
        Ok(SyncClient { inner: client })
    }

    fn start_session<'py>(
        &self,
        py: Python<'py>,
        options: Option<&[u8]>,
    ) -> PyResult<SyncSession> {
        let options = options_from_bytes::<mongodb::options::SessionOptions>(options)?;
        let rt = runtime()?;
        let inner = self.inner.clone();
        let session = py.detach(move || {
            rt.block_on(async move {
                let mut action = inner.start_session();
                if let Some(options) = options {
                    action = action.with_options(options);
                }
                action.await.map_err(raise_driver_error)
            })
        })?;
        Ok(SyncSession::new(session))
    }

    fn run_command<'py>(
        &self,
        py: Python<'py>,
        db: &str,
        command: &[u8],
        session: Option<&SyncSession>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        // Raw request side: one memcpy into the crate's RawDocumentBuf —
        // no Document decode, and run_raw_command passes the bytes through
        // without the re-serialize run_command(Document) does
        // (the C's equivalent is mongo-c-driver PR 2620; the raw-command
        // API itself is RUST-2555 / mongo-rust-driver #1894, v3.11.0).
        let doc = bson::RawDocumentBuf::from_bytes(command.to_vec()).map_err(to_pyerr)?;
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let sess = session.map(|s| s.session.clone());
        let out = py.detach(move || {
            rt.block_on(async move {
                let database = inner.database(&db);
                match &sess {
                    Some(s) => {
                        let mut guard = s.lock().await;
                        database
                            .run_raw_command(doc)
                            .session(&mut *guard)
                            .as_raw()
                            .await
                            .map_err(raise_driver_error)
                    }
                    None => database
                        .run_raw_command(doc)
                        .as_raw()
                        .await
                        .map_err(raise_driver_error),
                }
            })
        })?;
        // Raw reply: skip the Document decode and re-encode
        // (the C's equivalent is mongo-c-driver PR 2620; the raw-command
        // API itself is RUST-2555 / mongo-rust-driver #1894, v3.11.0).
        let bytes = out.into_bytes();
        Ok(PyBytes::new(py, &bytes))
    }

    fn insert_one<'py>(
        &self,
        py: Python<'py>,
        db: &str,
        coll: &str,
        document: &[u8],
        session: Option<&SyncSession>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let doc = bson::RawDocumentBuf::from_bytes(document.to_vec()).map_err(to_pyerr)?;
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let coll = coll.to_string();
        let sess = session.map(|s| s.session.clone());
        let out = py.detach(move || {
            rt.block_on(async move {
                // RawDocumentBuf passthrough: no decode/re-encode of the
                // document body (the large-document insert benchmark).
                let collection = inner.database(&db).collection::<bson::RawDocumentBuf>(&coll);
                let reply = match &sess {
                    Some(s) => {
                        let mut guard = s.lock().await;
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
                Ok::<_, PyErr>(bson::doc! {"inserted_id": reply})
            })
        })?;
        let bytes = doc_to_bytes(out)?;
        Ok(PyBytes::new(py, &bytes))
    }

    fn insert_many_raw<'py>(
        &self,
        py: Python<'py>,
        db: &str,
        coll: &str,
        documents: PyBackedBytes,
        session: Option<&SyncSession>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let coll = coll.to_string();
        let sess = session.map(|s| s.session.clone());
        let out = py.detach(move || {
            rt.block_on(async move {
                // Zero-copy ingest: `documents` (the caller's encoded
                // stream, kept alive by the PyBackedBytes handle owned by
                // this future) is walked into borrowed views; the crate's
                // eager conversion into its own RawDocumentBuf is the only
                // remaining copy. The buffer handle is owned by the future
                // itself, so the views' borrow is covered for the whole
                // call, session-lock await included.
                let docs = stream_docs(&documents)?;
                let collection = inner.database(&db).collection::<&bson::RawDocument>(&coll);
                let result = match &sess {
                    Some(s) => {
                        let mut guard = s.lock().await;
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
                // Shape inserted_ids as a list of {index, id} documents
                // (BSON documents cannot carry numeric keys).
                let mut sorted: Vec<(usize, bson::Bson)> =
                    result.inserted_ids.into_iter().collect();
                sorted.sort_by_key(|(k, _)| *k);
                let ids: Vec<bson::Bson> = sorted
                    .into_iter()
                    .map(|(idx, id)| {
                        bson::Bson::Document(bson::doc! {"index": idx as i64, "id": id})
                    })
                    .collect();
                Ok::<_, PyErr>(bson::doc! {"inserted_ids": ids})
            })
        })?;
        let bytes = doc_to_bytes(out)?;
        Ok(PyBytes::new(py, &bytes))
    }

    fn find_one<'py>(
        &self,
        py: Python<'py>,
        db: &str,
        coll: &str,
        filter: &[u8],
        options: &[u8],
        session: Option<&SyncSession>,
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let filter = doc_from_bytes(filter)?;
        let options = if options.is_empty() {
            mongodb::options::FindOneOptions::default()
        } else {
            bson::from_document::<mongodb::options::FindOneOptions>(doc_from_bytes(options)?)
                .map_err(to_pyerr)?
        };
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let coll = coll.to_string();
        let sess = session.map(|s| s.session.clone());
        let out = py.detach(move || {
            rt.block_on(async move {
                let collection = inner.database(&db).collection::<bson::RawDocumentBuf>(&coll);
                let raw = match &sess {
                    Some(s) => {
                        let mut guard = s.lock().await;
                        collection
                            .find_one(filter)
                            .with_options(options)
                            .session(&mut *guard)
                            .await
                            .map_err(raise_driver_error)?
                    }
                    None => collection
                        .find_one(filter)
                        .with_options(options)
                        .await
                        .map_err(raise_driver_error)?,
                };
                Ok::<_, PyErr>(raw.map(|r| r.into_bytes()))
            })
        })?;
        match out {
            Some(bytes) => Ok(Some(PyBytes::new(py, &bytes))),
            None => Ok(None),
        }
    }

    fn find(
        &self,
        py: Python<'_>,
        db: &str,
        coll: &str,
        filter: &[u8],
        options: &[u8],
        session: Option<&SyncSession>,
    ) -> PyResult<SyncCursor> {
        let filter = doc_from_bytes(filter)?;
        let options = if options.is_empty() {
            mongodb::options::FindOptions::default()
        } else {
            find_options_from_doc(&doc_from_bytes(options)?)?
        };
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let coll = coll.to_string();
        let sess = session.map(|s| s.session.clone());
        let cursor = py.detach(move || {
            rt.block_on(async move {
                let collection = inner.database(&db).collection::<bson::RawDocumentBuf>(&coll);
                match &sess {
                    Some(s) => {
                        let mut guard = s.lock().await;
                        let cursor = collection
                            .find(filter)
                            .with_options(options)
                            .session(&mut *guard)
                            .batch()
                            .await
                            .map_err(raise_driver_error)?;
                        Ok::<_, PyErr>(SyncCursor::new_sessioned(cursor, s.clone()))
                    }
                    None => {
                        let cursor = collection
                            .find(filter)
                            .with_options(options)
                            .batch()
                            .await
                            .map_err(raise_driver_error)?;
                        Ok(SyncCursor::new(cursor))
                    }
                }
            })
        })?;
        Ok(cursor)
    }

    fn update<'py>(
        &self,
        py: Python<'py>,
        db: &str,
        coll: &str,
        filter: &[u8],
        update: &[u8],
        many: bool,
        upsert: bool,
        session: Option<&SyncSession>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let filter_doc = doc_from_bytes(filter)?;
        let update_doc = doc_from_bytes(update)?;
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let coll = coll.to_string();
        let sess = session.map(|s| s.session.clone());
        let out = py.detach(move || {
            rt.block_on(async move {
                let modifications = update_modifications(update_doc)?;
                let collection = inner.database(&db).collection::<bson::Document>(&coll);
                let result = match &sess {
                    Some(s) => {
                        let mut guard = s.lock().await;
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
                Ok::<_, PyErr>(update_result_doc(result))
            })
        })?;
        let bytes = doc_to_bytes(out)?;
        Ok(PyBytes::new(py, &bytes))
    }

    fn replace_one<'py>(
        &self,
        py: Python<'py>,
        db: &str,
        coll: &str,
        filter: &[u8],
        replacement: &[u8],
        upsert: bool,
        session: Option<&SyncSession>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let filter_doc = doc_from_bytes(filter)?;
        let replacement_doc = doc_from_bytes(replacement)?;
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let coll = coll.to_string();
        let sess = session.map(|s| s.session.clone());
        let out = py.detach(move || {
            rt.block_on(async move {
                let collection = inner.database(&db).collection::<bson::Document>(&coll);
                let result = match &sess {
                    Some(s) => {
                        let mut guard = s.lock().await;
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
                Ok::<_, PyErr>(update_result_doc(result))
            })
        })?;
        let bytes = doc_to_bytes(out)?;
        Ok(PyBytes::new(py, &bytes))
    }

    fn delete<'py>(
        &self,
        py: Python<'py>,
        db: &str,
        coll: &str,
        filter: &[u8],
        many: bool,
        session: Option<&SyncSession>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let filter_doc = doc_from_bytes(filter)?;
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let coll = coll.to_string();
        let sess = session.map(|s| s.session.clone());
        let out = py.detach(move || {
            rt.block_on(async move {
                let collection = inner.database(&db).collection::<bson::Document>(&coll);
                let result = match &sess {
                    Some(s) => {
                        let mut guard = s.lock().await;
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
                Ok::<_, PyErr>(bson::doc! {"n": result.deleted_count as i64})
            })
        })?;
        let bytes = doc_to_bytes(out)?;
        Ok(PyBytes::new(py, &bytes))
    }

    fn aggregate(
        &self,
        py: Python<'_>,
        db: &str,
        coll: &str,
        pipeline: &[u8],
        options: &[u8],
        session: Option<&SyncSession>,
    ) -> PyResult<SyncCursor> {
        let stages = split_bson_stream(pipeline)?;
        let stage_docs: Vec<bson::Document> = stages
            .into_iter()
            .map(|raw| bson::Document::try_from(raw).map_err(to_pyerr))
            .collect::<PyResult<Vec<_>>>()?;
        let options = if options.is_empty() {
            bson::Document::new()
        } else {
            doc_from_bytes(options)?
        };
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let coll = coll.to_string();
        let sess = session.map(|s| s.session.clone());
        let cursor = py.detach(move || {
            rt.block_on(async move {
                let collection = inner.database(&db).collection::<bson::RawDocumentBuf>(&coll);
                match &sess {
                    Some(s) => {
                        let mut guard = s.lock().await;
                        let mut agg = collection
                            .aggregate(stage_docs)
                            .with_type::<bson::RawDocumentBuf>();
                        if let Ok(batch_size) = options.get_i64("batchSize") {
                            agg = agg.batch_size(batch_size as u32);
                        }
                        let cursor = agg
                            .session(&mut *guard)
                            .batch()
                            .await
                            .map_err(raise_driver_error)?;
                        Ok::<_, PyErr>(SyncCursor::new_sessioned(cursor, s.clone()))
                    }
                    None => {
                        let mut agg = collection
                            .aggregate(stage_docs)
                            .with_type::<bson::RawDocumentBuf>();
                        if let Ok(batch_size) = options.get_i64("batchSize") {
                            agg = agg.batch_size(batch_size as u32);
                        }
                        let cursor = agg.batch().await.map_err(raise_driver_error)?;
                        Ok(SyncCursor::new(cursor))
                    }
                }
            })
        })?;
        Ok(cursor)
    }

    fn count_documents<'py>(
        &self,
        py: Python<'py>,
        db: &str,
        coll: &str,
        filter: &[u8],
        session: Option<&SyncSession>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let filter_doc = doc_from_bytes(filter)?;
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let coll = coll.to_string();
        let sess = session.map(|s| s.session.clone());
        let out = py.detach(move || {
            rt.block_on(async move {
                let collection = inner.database(&db).collection::<bson::Document>(&coll);
                let count = match &sess {
                    Some(s) => {
                        let mut guard = s.lock().await;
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
                Ok::<_, PyErr>(bson::doc! {"n": count as i64})
            })
        })?;
        let bytes = doc_to_bytes(out)?;
        Ok(PyBytes::new(py, &bytes))
    }

    fn estimated_document_count<'py>(
        &self,
        py: Python<'py>,
        db: &str,
        coll: &str,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let coll = coll.to_string();
        let out = py.detach(move || {
            rt.block_on(async move {
                let count = inner
                    .database(&db)
                    .collection::<bson::Document>(&coll)
                    .estimated_document_count()
                    .await
                    .map_err(raise_driver_error)?;
                Ok::<_, PyErr>(bson::doc! {"n": count as i64})
            })
        })?;
        let bytes = doc_to_bytes(out)?;
        Ok(PyBytes::new(py, &bytes))
    }

    fn distinct<'py>(
        &self,
        py: Python<'py>,
        db: &str,
        coll: &str,
        field: &str,
        filter: &[u8],
        session: Option<&SyncSession>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let filter_doc = doc_from_bytes(filter)?;
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let coll = coll.to_string();
        let field = field.to_string();
        let sess = session.map(|s| s.session.clone());
        let out = py.detach(move || {
            rt.block_on(async move {
                let collection = inner.database(&db).collection::<bson::Document>(&coll);
                let values = match &sess {
                    Some(s) => {
                        let mut guard = s.lock().await;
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
                Ok::<_, PyErr>(bson::doc! {"values": values})
            })
        })?;
        let bytes = doc_to_bytes(out)?;
        Ok(PyBytes::new(py, &bytes))
    }

    /// Client-level bulk write: one client-bulkWrite command over the
    /// whole model stream. Each model arrives as a BSON document shaped
    /// {type, ns, document|filter|update|replacement, upsert, multi}.
    fn bulk_write<'py>(
        &self,
        py: Python<'py>,
        models: &[u8],
        ordered: bool,
        session: Option<&SyncSession>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let raw_models = split_bson_stream(models)?;
        let rt = runtime()?;
        let inner = self.inner.clone();
        let sess = session.map(|s| s.session.clone());
        let out = py.detach(move || {
            rt.block_on(async move {
                let parsed = parse_bulk_models(raw_models)?;
                let action = inner.bulk_write(parsed).ordered(ordered).verbose_results();
                let result = match &sess {
                    Some(s) => {
                        let mut guard = s.lock().await;
                        action
                            .session(&mut *guard)
                            .await
                            .map_err(raise_driver_error)?
                    }
                    None => action.await.map_err(raise_driver_error)?,
                };
                Ok::<_, PyErr>(bulk_result_doc(result))
            })
        })?;
        let bytes = doc_to_bytes(out)?;
        Ok(PyBytes::new(py, &bytes))
    }

    fn drop_database<'py>(&self, py: Python<'py>, db: &str) -> PyResult<()> {
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        py.detach(move || {
            rt.block_on(async move {
                inner
                    .database(&db)
                    .drop()
                    .await
                    .map_err(raise_driver_error)
            })
        })
    }

    fn drop_collection<'py>(&self, py: Python<'py>, db: &str, coll: &str) -> PyResult<()> {
        let rt = runtime()?;
        let inner = self.inner.clone();
        let db = db.to_string();
        let coll = coll.to_string();
        py.detach(move || {
            rt.block_on(async move {
                inner
                    .database(&db)
                    .collection::<bson::Document>(&coll)
                    .drop()
                    .await
                    .map_err(raise_driver_error)
            })
        })
    }
}

fn update_result_doc(result: mongodb::results::UpdateResult) -> bson::Document {
    let mut doc = bson::doc! {
        "n": result.matched_count as i64,
        "nModified": result.modified_count as i64,
    };
    if let Some(id) = result.upserted_id {
        doc.insert("upserted", id);
    }
    doc
}

#[pymodule]
fn _rdriver(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncClient>()?;
    m.add_class::<SyncCursor>()?;
    m.add_class::<SyncSession>()?;
    m.add_class::<sync_fast::SyncFastClient>()?;
    m.add_class::<AsyncClient>()?;
    m.add_class::<AsyncCursor>()?;
    m.add_class::<AsyncSession>()?;
    m.add("RDriverError", m.py().get_type::<RDriverError>())?;
    Ok(())
}

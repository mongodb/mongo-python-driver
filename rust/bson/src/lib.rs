//! `_rbson` — a Rust-backed BSON codec for PyMongo.
//!
//! Drop-in alternative to `bson._cbson` exposing the same six private
//! entry points with identical signatures and semantics (the C extension is
//! the behavioral reference):
//!
//! - `_dict_to_bson(document, check_keys, codec_options, top_level=True)`
//! - `_bson_to_dict(bson, codec_options)`
//! - `_decode_all(bson, codec_options)`
//! - `_element_to_dict(bson, position, obj_end, codec_options, raw_array)`
//! - `_raw_to_dict(bson, position, obj_end, codec_options, result, raw_array)`
//! - `_array_of_documents_to_buffer(array)`
//!
//! The module declares `gil_used = false` (free-threaded CPython support,
//! PYTHON-6301): every operation operates on per-call data, and the
//! process-wide statics (the key cache, the lazily-initialized errors and
//! types tables) are Mutex/OnceLock-protected. Importing the module into
//! more than one *interpreter* remains unsupported: those process-wide
//! statics would be shared across them.

mod buffer;
mod datetime_conv;
mod decode;
mod encode;
mod errors;
mod options;
mod types;

use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBytes, PyList, PyModule, PyTuple};

use buffer::Buffer;
use decode::{BSON_MAX_SIZE, BSON_MIN_SIZE};
use errors::invalid_bson;
use options::CodecOptionsData;
use types::Types;

/// A format-independent buffer view (`PyBUF_SIMPLE`): accepts any
/// contiguous single-byte exporter, including signed-byte buffers
/// (`memoryview.cast("b")`) that the typed `PyBuffer<u8>` rejects.
pub(crate) struct RawBuffer {
    view: pyo3::ffi::Py_buffer,
}

impl RawBuffer {
    pub(crate) fn get(object: &Bound<'_, PyAny>) -> PyResult<Self> {
        // SAFETY: zero-initialized view; released in Drop on failure.
        let mut view: pyo3::ffi::Py_buffer = unsafe { std::mem::zeroed() };
        // SAFETY: the view is released before returning the error.
        if unsafe {
            pyo3::ffi::PyObject_GetBuffer(object.as_ptr(), &mut view, pyo3::ffi::PyBUF_SIMPLE)
        } != 0
        {
            return Err(PyErr::fetch(object.py()));
        }
        Ok(Self { view })
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        // SAFETY: the view is live and the caller has applied the
        // `_get_buffer` checks (null, contiguity, itemsize).
        unsafe { std::slice::from_raw_parts(self.view.buf as *const u8, self.view.len as usize) }
    }
}

impl Drop for RawBuffer {
    fn drop(&mut self) {
        unsafe { pyo3::ffi::PyBuffer_Release(&mut self.view) };
    }
}

/// The C's `_get_buffer` checks: a misbehaving exporter can hand back
/// null, non-contiguous, or oversize-item buffers.
pub(crate) fn with_get_buffer_checks(view: &RawBuffer) -> PyResult<()> {
    // `!view->buf || view->len < 0`.
    if view.view.buf.is_null() || view.view.len < 0 {
        return Err(pyo3::exceptions::PyValueError::new_err("invalid buffer"));
    }
    // `!PyBuffer_IsContiguous(view, 'C')`.
    // SAFETY: the view is live and validly initialized.
    if unsafe { pyo3::ffi::PyBuffer_IsContiguous(&view.view, b'C' as _) } == 0 {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "must be a contiguous buffer",
        ));
    }
    // `view->itemsize != 1`.
    if view.view.itemsize != 1 {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "buffer data must be ascii or utf8",
        ));
    }
    Ok(())
}

/// True when any document in the stream is at least `threshold` bytes
/// (mirrors `_contains_view_eligible_doc`).
fn contains_view_eligible_doc(data: &[u8], threshold: usize) -> bool {
    let mut position = 0;
    while data.len() - position >= 4 {
        let size = u32::from_le_bytes(data[position..position + 4].try_into().unwrap()) as usize;
        if size < BSON_MIN_SIZE || size > data.len() - position {
            return false;
        }
        if size >= threshold {
            return true;
        }
        position += size;
    }
    false
}

/// Mirrors `_prepare_input_buffer`: for raw-document decoding, a mutable
/// or foreign buffer whose stream holds a view-eligible document is
/// copied to bytes.
///
/// `Types` is resolved before the buffer is acquired: its first-use
/// initialization runs Python, which must not happen while the exporter's
/// memory is borrowed as an immutable slice.
fn prepare_input_buffer<'py>(
    py: Python<'py>,
    object: &Bound<'py, PyAny>,
    options: &CodecOptionsData<'py>,
) -> PyResult<Bound<'py, PyAny>> {
    if !options.is_raw_bson
        || object.is_instance_of::<PyBytes>()
        || object.is_instance_of::<pyo3::types::PyByteArray>()
    {
        return Ok(object.clone());
    }
    let threshold = Types::get(py)?.raw_bson_view_threshold;
    let buffer = RawBuffer::get(object)?;
    with_get_buffer_checks(&buffer)?;
    let data = buffer.as_slice();
    if contains_view_eligible_doc(data, threshold) {
        // Copy so memoryview-backed views outlive the input.
        let copy = PyBytes::new(py, data);
        drop(buffer);
        Ok(copy.into_any())
    } else {
        drop(buffer);
        Ok(object.clone())
    }
}

/// Mirrors the C's `_get_buffer`: bytes are borrowed zero-copy; every
/// other buffer is copied first. Its memory is writable through other
/// paths, and `f` can run Python, so a shared slice would be unsound.
fn with_buffer_view<R>(
    object: &Bound<'_, PyAny>,
    f: impl FnOnce(&[u8]) -> PyResult<R>,
) -> PyResult<R> {
    if let Ok(bytes) = object.cast::<PyBytes>() {
        return f(bytes.as_bytes());
    }
    let buffer = RawBuffer::get(object)?;
    with_get_buffer_checks(&buffer)?;
    // Copy while the GIL is held and before any callback runs.
    let data = buffer.as_slice().to_vec();
    drop(buffer);
    f(&data)
}

/// Encodes a Python mapping to BSON bytes.
#[pyfunction]
#[pyo3(
    signature = (document, check_keys, codec_options, top_level = true),
    text_signature = "(document, check_keys, codec_options, top_level=True)"
)]
fn _dict_to_bson<'py>(
    py: Python<'py>,
    document: &Bound<'py, PyAny>,
    check_keys: bool,
    codec_options: &Bound<'py, PyAny>,
    top_level: bool,
) -> PyResult<Bound<'py, PyBytes>> {
    let options = CodecOptionsData::parse(codec_options)?;

    // A RawBSONDocument encodes to its raw bytes regardless of top_level
    // (mirrors the C).
    if let Some(marker) = options::read_type_marker(document)? {
        if marker == options::RAW_BSON_DOCUMENT_MARKER {
            let raw = document.getattr(pyo3::intern!(py, "raw"))?;
            return match raw.cast::<PyBytes>() {
                Ok(bytes) => Ok(bytes.clone()),
                Err(_) => {
                    // Copy via the buffer protocol.
                    let data = with_buffer_view(&raw, |data| Ok(data.to_vec()))?;
                    Ok(PyBytes::new(py, &data))
                }
            };
        }
    }

    let bytes = encode::dict_to_bson(py, document, check_keys, &options, top_level)?;
    Ok(PyBytes::new(py, &bytes))
}

/// PYTHON-6301 debug probe: PyUnicode_DecodeUTF8 with a caller-chosen
/// errors argument and nothing else. Isolates the raw decode call from the
/// rest of the element loop.
#[pyfunction]
#[pyo3(signature = (data, errors=None))]
fn debug_decode_utf8(py: Python<'_>, data: &[u8], errors: Option<&str>) -> PyResult<Py<PyAny>> {
    let errors_cstring = errors.map(|e| std::ffi::CString::new(e).unwrap());
    let errors_ptr = errors_cstring
        .as_ref()
        .map(|c| c.as_ptr())
        .unwrap_or(std::ptr::null());
    let ptr = unsafe {
        pyo3::ffi::PyUnicode_DecodeUTF8(data.as_ptr() as *const _, data.len() as _, errors_ptr)
    };
    let decoded = unsafe { Bound::from_owned_ptr_or_err(py, ptr)? };
    Ok(decoded.into_any().unbind())
}

/// Decodes a single BSON document into `codec_options.document_class`.
#[pyfunction]
fn _bson_to_dict<'py>(
    py: Python<'py>,
    bson: &Bound<'py, PyAny>,
    codec_options: &Bound<'py, PyAny>,
) -> PyResult<Py<PyAny>> {
    let options = CodecOptionsData::parse(codec_options)?;
    let owner = prepare_input_buffer(py, bson, &options)?;
    with_buffer_view(&owner, |data| {
        decode::bson_to_dict(
            py,
            &decode::DecodeInput {
                data,
                owner: Some(&owner),
            },
            &options,
        )
    })
}

/// Decodes a buffer containing one or more BSON documents into a list.
#[pyfunction]
fn _decode_all<'py>(
    py: Python<'py>,
    bson: &Bound<'py, PyAny>,
    codec_options: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let options = CodecOptionsData::parse(codec_options)?;
    let owner = prepare_input_buffer(py, bson, &options)?;
    with_buffer_view(&owner, |data| {
        let input = decode::DecodeInput {
            data,
            owner: Some(&owner),
        };
        let mut position = 0;
        let results = PyList::empty(py);
        while position < data.len() {
            let slice = &data[position..];
            let size = read_size_prefix(py, slice)?;
            if size > slice.len() {
                return Err(invalid_bson(py, "objsize too large"));
            }
            // Failures propagate unwrapped: the C wraps them deeper, in
            // get_value.
            let value = decode::elements_to_dict(py, &input, &slice[..size], &options)
                .map(|(value, _)| value)?;
            results.append(value)?;
            position += size;
        }
        Ok(results.into_any())
    })
}

/// Decodes documents from an FFI BsonArray: `ptr` is the address of an
/// array of `count` per-document BSON pointers, as produced by
/// `CursorResult.first_batch`. Mirrors the prototype's
/// `_cnative._decode_batch(data_ptr, count, options)`: each document is
/// decoded on the native side from its size prefix (PYTHON-6301).
///
/// # Safety
///
/// The pointer array and every document it points to must stay valid for
/// the duration of this call; the caller pins them (they live behind the
/// FFI callback's result for the decode window).
#[pyfunction]
fn _decode_all_from_ptrs<'py>(
    py: Python<'py>,
    ptr: usize,
    count: usize,
    codec_options: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let options = CodecOptionsData::parse(codec_options)?;
    if ptr == 0 && count > 0 {
        return Err(invalid_bson(py, "null pointer array"));
    }
    let ptrs = unsafe { std::slice::from_raw_parts(ptr as *const *const u8, count) };
    let results = PyList::empty(py);
    for &doc_ptr in ptrs {
        if doc_ptr.is_null() {
            return Err(invalid_bson(py, "null document pointer"));
        }
        // Read the document's size prefix and validate it BEFORE
        // constructing the slice: a lying prefix must not become an
        // oversized from_raw_parts view (mirrors read_size_prefix's
        // bounds; PYTHON-6301 review hardening).
        let size_bytes = unsafe { std::slice::from_raw_parts(doc_ptr, 4) };
        let size = i32::from_le_bytes(size_bytes.try_into().unwrap());
        if size < BSON_MIN_SIZE as i32 {
            return Err(invalid_bson(py, "objsize too small"));
        }
        if size as usize > BSON_MAX_SIZE {
            return Err(invalid_bson(py, "objsize too large"));
        }
        let size = size as usize;
        let data = unsafe { std::slice::from_raw_parts(doc_ptr, size) };
        // The document must be NUL-terminated like the C requires.
        if data[size - 1] != 0 {
            return Err(invalid_bson(py, "document not null terminated"));
        }
        let input = decode::DecodeInput { data, owner: None };
        let value = decode::elements_to_dict(py, &input, data, &options)
            .map(|(value, _)| value)?;
        results.append(value)?;
    }
    Ok(results.into_any())
}

/// Copies documents from an FFI BsonArray's per-document pointer array
/// into one contiguous buffer. The waker bridge's worker-side capture:
/// the FFI callback's buffers die with the callback, so the worker makes
/// one cheap memcpy pass and the event-loop thread decodes the returned
/// bytes later with `_decode_all`.
///
/// # Safety
///
/// The pointer array and every document it points to must stay valid for
/// the duration of this call.
#[pyfunction]
fn _copy_docs_from_ptrs(py: Python<'_>, ptr: usize, count: usize) -> PyResult<Py<PyBytes>> {
    if ptr == 0 && count > 0 {
        return Err(invalid_bson(py, "null pointer array"));
    }
    let ptrs = unsafe { std::slice::from_raw_parts(ptr as *const *const u8, count) };
    // Validate every document first, then copy, so a bad pointer cannot
    // leave a half-written buffer behind (mirrors _decode_all_from_ptrs's
    // bounds hardening).
    let mut sizes = Vec::with_capacity(count);
    let mut total = 0usize;
    for &doc_ptr in ptrs {
        if doc_ptr.is_null() {
            return Err(invalid_bson(py, "null document pointer"));
        }
        let size_bytes = unsafe { std::slice::from_raw_parts(doc_ptr, 4) };
        let size = i32::from_le_bytes(size_bytes.try_into().unwrap());
        if size < BSON_MIN_SIZE as i32 {
            return Err(invalid_bson(py, "objsize too small"));
        }
        if size as usize > BSON_MAX_SIZE {
            return Err(invalid_bson(py, "objsize too large"));
        }
        let size = size as usize;
        let data = unsafe { std::slice::from_raw_parts(doc_ptr, size) };
        if data[size - 1] != 0 {
            return Err(invalid_bson(py, "document not null terminated"));
        }
        sizes.push(size);
        total += size;
    }
    let mut out = Vec::with_capacity(total);
    for (i, &doc_ptr) in ptrs.iter().enumerate() {
        let data = unsafe { std::slice::from_raw_parts(doc_ptr, sizes[i]) };
        out.extend_from_slice(data);
    }
    Ok(PyBytes::new(py, &out).unbind())
}

/// Reads the 4-byte size prefix of the next document and validates it.
fn read_size_prefix(py: Python<'_>, data: &[u8]) -> PyResult<usize> {
    if data.len() < BSON_MIN_SIZE {
        return Err(invalid_bson(py, "not enough data for a BSON document"));
    }
    // The size prefix is a signed int32; negative (or zero) is invalid.
    let size = i32::from_le_bytes([data[0], data[1], data[2], data[3]]);
    if size < BSON_MIN_SIZE as i32 {
        return Err(invalid_bson(py, "invalid message size"));
    }
    let size = size as usize;
    if size > data.len() {
        return Err(invalid_bson(py, "objsize too large"));
    }
    if data[size - 1] != 0 {
        return Err(invalid_bson(py, "bad eoo"));
    }
    Ok(size)
}

fn rewrap(py: Python<'_>, err: PyErr) -> PyErr {
    decode::rewrap_as_invalid_bson(py, err)
}

/// Decodes a single key/value pair at `position`, returning
/// `(name, value, new_position)`. The input must be bytes.
#[pyfunction]
#[pyo3(signature = (bson, position, obj_end, codec_options, raw_array=false))]
fn _element_to_dict<'py>(
    py: Python<'py>,
    bson: &Bound<'py, PyAny>,
    position: u32,
    obj_end: u32,
    codec_options: &Bound<'py, PyAny>,
    raw_array: bool,
) -> PyResult<Bound<'py, PyAny>> {
    let bytes = bson.cast::<PyBytes>().map_err(|_| {
        pyo3::exceptions::PyTypeError::new_err(
            "argument to _element_to_dict must be a bytes object",
        )
    })?;
    let options = CodecOptionsData::parse(codec_options)?;
    let data = bytes.as_bytes();
    let input = decode::DecodeInput {
        data,
        owner: Some(bson),
    };
    let max = obj_end as usize;
    let mut pos = position as usize;
    if pos > max || max > data.len() {
        return Err(invalid_bson(py, "bad object or element length"));
    }
    if pos >= max {
        return Err(invalid_bson(py, "field name too large"));
    }
    let type_byte = data[pos];
    pos += 1;
    let name_start = pos;
    while pos < max && data[pos] != 0 {
        pos += 1;
    }
    if pos >= max {
        return Err(invalid_bson(py, "field name too large"));
    }
    let name_bytes = &data[name_start..pos];
    pos += 1; // skip the NUL

    // The name decodes before the value (mirrors the C); a
    // UnicodeDecodeError is wrapped in InvalidBSON.
    let name = decode::decode_key(py, name_bytes, &options).map_err(|err| rewrap(py, err))?;
    let (value, new_position) = decode::get_value_with_raw_array(
        py, &input, name_bytes, type_byte, pos, max, &options, raw_array,
    )
    .map_err(|err| rewrap(py, err))?;
    // Converter failures propagate unwrapped (the C's _element_to_dict).
    let value = decode::apply_decoder(py, value, &options)?;
    let result = PyTuple::new(
        py,
        [
            name.unbind(),
            value,
            new_position.into_pyobject(py)?.into_any().unbind(),
        ],
    )?;
    Ok(result.into_any())
}

/// Decodes all elements of a raw BSON document into an existing mapping
/// (`result`), used by RawBSONDocument's lazy inflation. Returns `result`.
#[pyfunction]
#[pyo3(signature = (bson, position, obj_end, codec_options, result_mapping, raw_array=false))]
fn _raw_to_dict<'py>(
    py: Python<'py>,
    bson: &Bound<'py, PyAny>,
    position: u32,
    obj_end: u32,
    codec_options: &Bound<'py, PyAny>,
    result_mapping: &Bound<'py, PyAny>,
    raw_array: bool,
) -> PyResult<Py<PyAny>> {
    let options = CodecOptionsData::parse(codec_options)?;
    let owner = prepare_input_buffer(py, bson, &options)?;
    with_buffer_view(&owner, |data| {
        let input = decode::DecodeInput {
            data,
            owner: Some(&owner),
        };
        // obj_end must be the index of the document's eoo byte.
        if obj_end as usize == 0
            || obj_end as usize >= data.len()
            || position > obj_end
            || data[obj_end as usize] != 0
        {
            return Err(invalid_bson(py, "bad object or element length"));
        }
        let end = obj_end as usize - 1;
        let mut pos = position as usize;
        while pos < end {
            let type_byte = data[pos];
            pos += 1;
            // The name scan is bounded by obj_end (the eoo index), not
            // end: a no-payload final value (None, MinKey, MaxKey) puts
            // its NUL at obj_end - 1.
            let name_start = pos;
            while pos < obj_end as usize && data[pos] != 0 {
                pos += 1;
            }
            if pos >= obj_end as usize {
                return Err(invalid_bson(py, "field name too large"));
            }
            let name_bytes = &data[name_start..pos];
            pos += 1; // skip the NUL

            // The name decodes before the value (mirrors the C).
            let name =
                decode::decode_key(py, name_bytes, &options).map_err(|err| rewrap(py, err))?;
            let (value, new_pos) = decode::get_value_with_raw_array(
                py,
                &input,
                name_bytes,
                type_byte,
                pos,
                // Values are bounded by the eoo index (the C passes
                // obj_end as max).
                obj_end as usize,
                &options,
                raw_array,
            )
            .map_err(|err| rewrap(py, err))?;
            pos = new_pos;
            // Converter failures propagate unwrapped (the C's
            // _element_to_dict).
            let value = decode::apply_decoder(py, value, &options)?;

            result_mapping.set_item(name, value)?;
        }
        if pos != obj_end as usize {
            return Err(invalid_bson(py, "bad object or element length"));
        }
        Ok(result_mapping.clone().unbind())
    })
}

/// Converts a BSON array-of-documents into a stream of concatenated BSON
/// documents (used for batched write commands).
#[pyfunction]
fn _array_of_documents_to_buffer<'py>(
    py: Python<'py>,
    array: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    with_buffer_view(array, |data| {
        if data.len() < BSON_MIN_SIZE {
            return Err(invalid_bson(py, "not enough data for a BSON document"));
        }
        let size = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
        if size != data.len() || size < BSON_MIN_SIZE {
            return Err(invalid_bson(py, "objsize too large"));
        }
        if data[size - 1] != 0 {
            return Err(invalid_bson(py, "bad eoo"));
        }

        let mut buffer = Buffer::new();
        let mut position = 4;
        while position < size - 1 {
            // Verify the value is an embedded document.
            let type_byte = data[position];
            if type_byte != 3 {
                return Err(invalid_bson(py, "array element was not an object"));
            }
            position += 1;
            // Skip the key.
            while position < size && data[position] != 0 {
                position += 1;
            }
            if position >= size {
                return Err(invalid_bson(py, "invalid array content"));
            }
            position += 1;
            if position >= size || size - position < BSON_MIN_SIZE {
                return Err(invalid_bson(py, "invalid array content"));
            }
            let value_length =
                u32::from_le_bytes(data[position..position + 4].try_into().unwrap()) as usize;
            if value_length < BSON_MIN_SIZE {
                return Err(invalid_bson(py, "invalid message size"));
            }
            if value_length >= size - position {
                return Err(invalid_bson(py, "invalid array content"));
            }
            buffer.write_bytes(&data[position..position + value_length])?;
            position += value_length;
        }
        if position != size - 1 {
            return Err(invalid_bson(py, "bad object or element length"));
        }
        Ok(PyBytes::new(py, &buffer.into_vec()).into_any())
    })
}

/// Encodes a sequence of documents into one contiguous buffer.
/// Returns (buffer, offsets): offsets[i] is the byte offset of documents[i].
/// Matches the prototype's `_cnative._encode_docs_contiguous`: check_keys
/// is false and top_level is true on every document (PYTHON-6301).
#[pyfunction]
fn _encode_docs_contiguous<'py>(
    py: Python<'py>,
    documents: &Bound<'py, PyAny>,
    codec_options: &Bound<'py, PyAny>,
) -> PyResult<(Bound<'py, PyBytes>, Bound<'py, PyList>)> {
    let options = CodecOptionsData::parse(codec_options)?;
    let mut buf = Buffer::new();
    let offsets = PyList::empty(py);
    for doc in documents.try_iter()? {
        let doc = doc?;
        offsets.append(buf.len())?;
        encode::write_dict(py, &mut buf, &doc, false, &options, true)?;
    }
    Ok((PyBytes::new(py, &buf.into_vec()), offsets))
}

/// No-op, used by the FFI overhead microbenchmark (PYTHON-6301).
#[pyfunction]
fn _noop() {}

#[pymodule(gil_used = false)]
fn _rbson(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(_dict_to_bson, module)?)?;
    module.add_function(wrap_pyfunction!(_bson_to_dict, module)?)?;
    module.add_function(wrap_pyfunction!(debug_decode_utf8, module)?)?;
    module.add_function(wrap_pyfunction!(_decode_all, module)?)?;
    module.add_function(wrap_pyfunction!(_decode_all_from_ptrs, module)?)?;
    module.add_function(wrap_pyfunction!(_copy_docs_from_ptrs, module)?)?;
    module.add_function(wrap_pyfunction!(_element_to_dict, module)?)?;
    module.add_function(wrap_pyfunction!(_raw_to_dict, module)?)?;
    module.add_function(wrap_pyfunction!(_array_of_documents_to_buffer, module)?)?;
    module.add_function(wrap_pyfunction!(_encode_docs_contiguous, module)?)?;
    module.add_function(wrap_pyfunction!(_noop, module)?)?;
    Ok(())
}

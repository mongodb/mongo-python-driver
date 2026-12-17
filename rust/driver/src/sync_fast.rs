//! The direct-drive sync entry: a raw blocking-socket `run_command` for
//! the sync-entry sizing measurement (PYTHON-6314).
//!
//! Scope: run_command ONLY. No sessions, no compression, no
//! retryable-writes semantics, no topology events, no pooling beyond
//! one persistent connection. The hot path never touches the tokio
//! runtime or the crate: a std blocking socket, hand-encoded OP_MSG
//! framing, the `$db` appended to the caller's command bytes, and the
//! reply's body bytes returned raw (decode happens in Python).
//!
//! The pool dials the URI's seeds and discovers the primary from the
//! rejected hellos' `hosts` arrays (the perf host's replica set
//! elects its primary anywhere in the seed list — dialing the seeds
//! blindly cannot find it). TLS is rustls `StreamOwned` over the
//! blocking socket: `tlsCAFile` pins the root, `tlsAllowInvalidCertificates`
//! installs a no-op verifier, and `tlsCertificateKeyFile` (a combined
//! PEM) is presented as the client cert — the perf hosts' TLS servers
//! reject cert-less clients (a deliberate deviation from the
//! sibling's no-client-certs scope; required to connect there).
//!
//! Checkout-FAILURE path: a dead/unreachable primary surfaces as a
//! plain Python RuntimeError (no panic, no abort) — the micro verifies
//! this in a subprocess.

use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Mutex;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(30);
/// OP_MSG opcode.
const OP_MSG: i32 = 2013;

#[derive(Clone)]
struct HostPort {
    host: String,
    port: u16,
}

impl HostPort {
    fn key(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

enum Wire {
    Plain(TcpStream),
    Tls(rustls::StreamOwned<rustls::ClientConnection, TcpStream>),
}

impl Wire {
    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        match self {
            Wire::Plain(s) => s.write_all(buf),
            Wire::Tls(s) => s.write_all(buf),
        }
    }

    fn read_exact(&mut self, buf: &mut [u8]) -> std::io::Result<()> {
        match self {
            Wire::Plain(s) => s.read_exact(buf),
            Wire::Tls(s) => s.read_exact(buf),
        }
    }
}

#[pyclass]
pub(crate) struct SyncFastClient {
    conn: Mutex<Option<(Wire, HostPort)>>,
    primary: Mutex<Option<HostPort>>,
    seeds: Vec<HostPort>,
    tls: bool,
    ca_file: Option<String>,
    client_key_file: Option<String>,
    allow_invalid_certs: bool,
    request_id: AtomicI32,
}

/// Append `$db` to a BSON command document (byte surgery: strip the
/// terminator, extend, re-length).
fn with_db(cmd: &[u8], db: &str) -> PyResult<Vec<u8>> {
    if cmd.len() < 5 {
        return Err(crate::to_pyerr("command document is too short"));
    }
    let doc_len = i32::from_le_bytes([cmd[0], cmd[1], cmd[2], cmd[3]]) as usize;
    if doc_len != cmd.len() || cmd[doc_len - 1] != 0 {
        return Err(crate::to_pyerr(
            "command bytes are not exactly one BSON document",
        ));
    }
    let mut out = Vec::with_capacity(doc_len + 5 + db.len() + 4);
    out.extend_from_slice(&cmd[..doc_len - 1]);
    out.push(0x02); // string element
    out.extend_from_slice(b"$db\0");
    out.extend_from_slice(&((db.len() + 1) as i32).to_le_bytes());
    out.extend_from_slice(db.as_bytes());
    out.push(0x00); // the string's terminator
    out.push(0x00); // the document's terminator
    let total = out.len() as i32;
    out[0..4].copy_from_slice(&total.to_le_bytes());
    Ok(out)
}

/// Hand-encode `{"hello": {"helloOk": true}, "$db": "admin"}`.
fn hello_body() -> Vec<u8> {
    // Inner doc {"helloOk": true}: len(4) + 0x08 + "helloOk\0"(8) + bool(1) + term(1) = 15
    let inner: &[u8] = &[
        15, 0, 0, 0, 0x08, b'h', b'e', b'l', b'l', b'o', b'O', b'k', 0, 1, 0,
    ];
    // Elements: 0x03 "hello\0" + inner (1 + 6 + 15 = 22) | 0x02 "$db\0" + len(6) + "admin\0" (1 + 4 + 4 + 6 = 15)
    // Total: 4 + 22 + 15 + 1 = 42
    let mut out = Vec::with_capacity(42);
    out.extend_from_slice(&42i32.to_le_bytes());
    out.push(0x03); // embedded document
    out.extend_from_slice(b"hello\0");
    out.extend_from_slice(inner);
    out.push(0x02); // string
    out.extend_from_slice(b"$db\0");
    out.extend_from_slice(&6i32.to_le_bytes());
    out.extend_from_slice(b"admin\0");
    out.push(0x00);
    out
}

fn frame(body: &[u8], request_id: i32) -> Vec<u8> {
    // OP_MSG: header(16: len, requestID, responseTo=0, opcode) + flagBits(4)
    // + section kind 0 + the body document.
    let len = (16 + 4 + 1 + body.len()) as i32;
    let mut out = Vec::with_capacity(len as usize);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&request_id.to_le_bytes());
    out.extend_from_slice(&0i32.to_le_bytes());
    out.extend_from_slice(&OP_MSG.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.push(0u8);
    out.extend_from_slice(body);
    out
}

/// Read one OP_MSG reply and return the first section's body document.
fn read_reply(wire: &mut Wire) -> std::io::Result<Vec<u8>> {
    let mut header = [0u8; 16];
    wire.read_exact(&mut header)?;
    let len = i32::from_le_bytes([header[0], header[1], header[2], header[3]]) as usize;
    if len < 21 || len > 64 * 1024 * 1024 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("implausible reply length {len}"),
        ));
    }
    let mut rest = vec![0u8; len - 16];
    wire.read_exact(&mut rest)?;
    // rest = flagBits(4) + kind(1) + doc...
    if rest[4] != 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "reply's first section is not kind 0",
        ));
    }
    Ok(rest[5..].to_vec())
}

impl SyncFastClient {
    fn parse_uri(uri: &str) -> PyResult<(Vec<HostPort>, bool, Option<String>, Option<String>, bool)> {
        let (before_query, query) = uri.split_once('?').unwrap_or((uri, ""));
        let rest = before_query
            .strip_prefix("mongodb://")
            .ok_or_else(|| crate::to_pyerr("sync-fast: only mongodb:// URIs are supported"))?;
        // Strip credentials if present, then the path.
        let authority = rest.split('/').next().unwrap_or(rest);
        let authority = authority.rsplit('@').next().unwrap_or(authority);
        let mut seeds = Vec::new();
        for h in authority.split(',') {
            let h = h.trim();
            if h.is_empty() {
                continue;
            }
            let (host, port) = h.rsplit_once(':').unwrap_or((h, "27017"));
            let port: u16 = port
                .parse()
                .map_err(|_| crate::to_pyerr(format!("sync-fast: bad port in {h:?}")))?;
            seeds.push(HostPort {
                host: host.to_string(),
                port,
            });
        }
        if seeds.is_empty() {
            return Err(crate::to_pyerr("sync-fast: the URI lists no hosts"));
        }
        let mut tls = false;
        let mut ca_file = None;
        let mut client_key_file = None;
        let mut allow_invalid_certs = false;
        for kv in query.split('&') {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            match k {
                "tls" => tls = v == "true",
                "tlsCAFile" => ca_file = Some(v.to_string()),
                "tlsCertificateKeyFile" => client_key_file = Some(v.to_string()),
                "tlsAllowInvalidCertificates" => allow_invalid_certs = v == "true",
                _ => {}
            }
        }
        Ok((seeds, tls, ca_file, client_key_file, allow_invalid_certs))
    }

    fn dial(&self, hp: &HostPort) -> PyResult<(Wire, HostPort)> {
        let addr = format!("{}:{}", hp.host, hp.port);
        let stream = TcpStream::connect(&addr)
            .map_err(|e| crate::to_pyerr(format!("sync-fast: dial {addr}: {e}")))?;
        stream.set_nodelay(true).ok();
        stream
            .set_read_timeout(Some(TIMEOUT))
            .map_err(|e| crate::to_pyerr(format!("sync-fast: {e}")))?;
        stream
            .set_write_timeout(Some(TIMEOUT))
            .map_err(|e| crate::to_pyerr(format!("sync-fast: {e}")))?;
        if !self.tls {
            return Ok((Wire::Plain(stream), hp.clone()));
        }
        // TLS: roots from tlsCAFile, or a no-op verifier under
        // tlsAllowInvalidCertificates. The provider is pinned to RING
        // explicitly: the mongodb crate's graph also carries
        // aws-lc-rs (3.11.0's default), and rustls refuses to
        // auto-detect a provider when the process has both.
        let builder = rustls::ClientConfig::builder_with_provider(
            rustls::crypto::ring::default_provider().into(),
        )
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .map_err(to_config_err)?;
        let config = if self.allow_invalid_certs && self.ca_file.is_none() {
            let cfg = builder
                .dangerous()
                .with_custom_certificate_verifier(std::sync::Arc::new(NoVerify));
            match &self.client_key_file {
                Some(pem) => {
                    let (certs, key) = load_client_pem(pem)?;
                    cfg.with_client_auth_cert(certs, key).map_err(to_config_err)?
                }
                None => cfg.with_no_client_auth(),
            }
        } else {
            let ca_path = self.ca_file.as_ref().ok_or_else(|| {
                crate::to_pyerr("sync-fast: tls=true requires tlsCAFile or tlsAllowInvalidCertificates")
            })?;
            let mut roots = rustls::RootCertStore::empty();
            let mut reader = std::io::BufReader::new(
                std::fs::File::open(ca_path)
                    .map_err(|e| crate::to_pyerr(format!("sync-fast: open {ca_path}: {e}")))?,
            );
            for cert in rustls_pemfile::certs(&mut reader) {
                let cert = cert.map_err(|e| crate::to_pyerr(format!("sync-fast: ca pem: {e}")))?;
                roots
                    .add(cert)
                    .map_err(|e| crate::to_pyerr(format!("sync-fast: ca add: {e}")))?;
            }
            let cfg = builder.with_root_certificates(roots);
            match &self.client_key_file {
                Some(pem) => {
                    let (certs, key) = load_client_pem(pem)?;
                    cfg.with_client_auth_cert(certs, key).map_err(to_config_err)?
                }
                None => cfg.with_no_client_auth(),
            }
        };
        let server_name = rustls::pki_types::ServerName::try_from(hp.host.clone())
            .map_err(|e| crate::to_pyerr(format!("sync-fast: server name: {e}")))?;
        let conn = rustls::ClientConnection::new(std::sync::Arc::new(config), server_name)
            .map_err(|e| crate::to_pyerr(format!("sync-fast: tls: {e}")))?;
        Ok((Wire::Tls(rustls::StreamOwned::new(conn, stream)), hp.clone()))
    }

    /// Dial hosts until a primary answers hello; record its `hosts` set.
    fn connect_primary(&self) -> PyResult<(Wire, HostPort)> {
        // The candidate order: the recorded primary, then the seeds.
        let recorded = self.primary.lock().unwrap().clone();
        let mut candidates: Vec<HostPort> = Vec::new();
        if let Some(p) = recorded {
            candidates.push(p);
        }
        candidates.extend(self.seeds.iter().cloned());
        let mut discovered: Vec<HostPort> = Vec::new();
        let mut last_err = String::from("no host answered");
        for hp in &candidates {
            match self.try_hello(hp) {
                Ok((wire, is_primary, hosts)) => {
                    for h in hosts {
                        if !self.seeds.iter().any(|s| s.key() == h.key())
                            && !candidates.iter().any(|c| c.key() == h.key())
                        {
                            discovered.push(h);
                        }
                    }
                    if is_primary {
                        return Ok((wire, hp.clone()));
                    }
                    last_err = format!("{} is not the primary", hp.key());
                }
                Err(e) => {
                    last_err = format!("{}: {}", hp.key(), e);
                }
            }
        }
        // The discovered members (the primary can live outside the seed
        // list): try them too.
        for hp in discovered {
            if let Ok((wire, true, _)) = self.try_hello(&hp) {
                return Ok((wire, hp));
            }
        }
        Err(crate::to_pyerr(format!(
            "sync-fast: no primary found: {last_err}"
        )))
    }

    /// Dial + hello; returns (wire, is_primary, the reply's hosts set).
    fn try_hello(&self, hp: &HostPort) -> PyResult<(Wire, bool, Vec<HostPort>)> {
        let (mut wire, _) = self.dial(hp).map_err(|e| crate::to_pyerr(format!("{e}")))?;
        let packet = frame(&hello_body(), self.request_id.fetch_add(1, Ordering::Relaxed));
        wire.write_all(&packet)
            .map_err(|e| crate::to_pyerr(format!("sync-fast: hello write: {e}")))?;
        let reply = read_reply(&mut wire)
            .map_err(|e| crate::to_pyerr(format!("sync-fast: hello read: {e}")))?;
        let doc = bson::Document::from_reader(&reply[..])
            .map_err(|e| crate::to_pyerr(format!("sync-fast: hello parse: {e}")))?;
        let is_primary = doc.get("isWritablePrimary").or_else(|| doc.get("ismaster")).and_then(|v| v.as_bool()).unwrap_or(false);
        let hosts = doc
            .get("hosts")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str())
                    .filter_map(|s| {
                        s.rsplit_once(':').map(|(h, p)| HostPort {
                            host: h.to_string(),
                            port: p.parse().unwrap_or(27017),
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        Ok((wire, is_primary, hosts))
    }
}

/// The dangerous no-op verifier behind tlsAllowInvalidCertificates.
#[derive(Debug)]
struct NoVerify;

impl rustls::client::danger::ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ED25519,
            rustls::SignatureScheme::RSA_PSS_SHA256,
        ]
    }
}

fn to_config_err(e: rustls::Error) -> PyErr {
    crate::to_pyerr(format!("sync-fast: tls config: {e}"))
}

fn load_client_pem(path: &str) -> PyResult<(Vec<rustls::pki_types::CertificateDer<'static>>, rustls::pki_types::PrivateKeyDer<'static>)> {
    let mut reader = std::io::BufReader::new(
        std::fs::File::open(path).map_err(|e| crate::to_pyerr(format!("sync-fast: open {path}: {e}")))?,
    );
    let mut certs = Vec::new();
    let mut key = None;
    for item in rustls_pemfile::read_all(&mut reader) {
        match item.map_err(|e| crate::to_pyerr(format!("sync-fast: pem: {e}")))? {
            rustls_pemfile::Item::X509Certificate(cert) => certs.push(cert),
            rustls_pemfile::Item::Pkcs8Key(k) => key = Some(rustls::pki_types::PrivateKeyDer::Pkcs8(k)),
            rustls_pemfile::Item::Pkcs1Key(k) => key = Some(rustls::pki_types::PrivateKeyDer::Pkcs1(k)),
            rustls_pemfile::Item::Sec1Key(k) => key = Some(rustls::pki_types::PrivateKeyDer::Sec1(k)),
            _ => {}
        }
    }
    let key = key.ok_or_else(|| crate::to_pyerr(format!("sync-fast: {path} carries no private key")))?;
    Ok((certs, key))
}

#[pymethods]
impl SyncFastClient {
    #[new]
    fn new(uri: &str) -> PyResult<Self> {
        let (seeds, tls, ca_file, client_key_file, allow_invalid_certs) =
            Self::parse_uri(uri)?;
        Ok(SyncFastClient {
            conn: Mutex::new(None),
            primary: Mutex::new(None),
            seeds,
            tls,
            ca_file,
            client_key_file,
            allow_invalid_certs,
            request_id: AtomicI32::new(1),
        })
    }

    /// Run one command (raw BSON bytes in, raw reply bytes out).
    fn run_command<'py>(
        &self,
        py: Python<'py>,
        db: &str,
        command: &[u8],
    ) -> PyResult<Bound<'py, PyBytes>> {
        let body = with_db(command, db)?;
        let packet = frame(&body, self.request_id.fetch_add(1, Ordering::Relaxed));
        let reply = py.detach(|| -> PyResult<Vec<u8>> {
            // A one-connection "pool": reuse the primary's connection;
            // redial (and re-discover) on any error.
            let mut guard = self.conn.lock().unwrap();
            for _ in 0..2 {
                if guard.is_none() {
                    let (wire, primary) = self.connect_primary()?;
                    self.primary.lock().unwrap().replace(primary.clone());
                    *guard = Some((wire, primary));
                }
                let outcome = {
                    let wire = &mut guard.as_mut().unwrap().0;
                    wire.write_all(&packet).and_then(|_| read_reply(wire))
                };
                match outcome {
                    Ok(reply) => return Ok(reply),
                    Err(e) => {
                        // The connection is suspect: drop it and retry
                        // once through discovery.
                        *guard = None;
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        ) {
                            return Err(crate::to_pyerr(format!(
                                "sync-fast: command timed out: {e}"
                            )));
                        }
                    }
                }
            }
            Err(crate::to_pyerr("sync-fast: command failed after redial"))
        })?;
        Ok(PyBytes::new(py, &reply))
    }

    fn close(&self) {
        self.conn.lock().unwrap().take();
    }
}

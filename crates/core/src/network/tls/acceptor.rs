// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use metrics::{counter, gauge};
use rustls::ServerConnection;
use rustls::crypto::SupportedKxGroup;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::server::TlsStream;
use tokio_util::either::Either;

use restate_types::config::TlsMode;

use crate::metric_definitions::{
    TLS_ACTIVE_CONNECTIONS, TLS_CONNECTIONS_TOTAL, TLS_HANDSHAKE_ERRORS_TOTAL, TLS_HANDSHAKES_TOTAL,
};
use crate::network::net_util::Error;

use super::TlsServerConfig;

/// Upper bound on a TLS handshake (and, in `Required` mode, waiting for the
/// ClientHello) on a newly accepted TCP connection. Runs in the per-connection
/// task so a slow peer cannot stall the accept loop.
pub const TLS_NEGOTIATION_TIMEOUT: Duration = Duration::from_secs(15);

/// Whether an active [`TcpTlsAcceptor`] permits plaintext alongside TLS.
/// [`TlsMode::Off`] is unrepresentable here: when TLS is off, no acceptor exists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TlsEnforcement {
    /// Sniff the first byte (`0x16` = TLS ClientHello) to accept TLS and
    /// plaintext on the same port (`allow` / `prefer`).
    Optional,
    /// Every connection must complete a TLS handshake (`require`).
    Required,
}

/// Accepts inbound TCP connections for one listener according to its TLS
/// enforcement policy and hot-swappable [`TlsServerConfig`].
#[derive(Clone)]
pub struct TcpTlsAcceptor {
    config: TlsServerConfig,
    enforcement: TlsEnforcement,
}

impl TcpTlsAcceptor {
    /// Builds an acceptor for `mode`, returning `None` when `mode` is [`TlsMode::Off`].
    pub fn from_mode(config: TlsServerConfig, mode: TlsMode) -> Option<Self> {
        let enforcement = match mode {
            TlsMode::Off => return None,
            TlsMode::Allow | TlsMode::Prefer => TlsEnforcement::Optional,
            TlsMode::Require => TlsEnforcement::Required,
        };
        Some(Self {
            config,
            enforcement,
        })
    }

    pub fn new(config: TlsServerConfig, enforcement: TlsEnforcement) -> Self {
        Self {
            config,
            enforcement,
        }
    }

    pub fn enforcement(&self) -> TlsEnforcement {
        self.enforcement
    }

    pub fn listener(&self) -> &'static str {
        self.config.listener()
    }

    /// Negotiates the transport on `tcp_stream`.
    ///
    /// Returns `Ok(None)` when `cancel` fires or the peer closes before sending
    /// any bytes (such as TCP-connect health probes), in all enforcement modes.
    pub async fn accept(
        &self,
        tcp_stream: TcpStream,
        cancel: impl Future<Output = ()>,
    ) -> Result<Option<AcceptedTcpStream>, Error> {
        let listener = self.config.listener();

        let negotiate = async {
            match self.enforcement {
                TlsEnforcement::Required => {
                    // Single 15s budget covers waiting for the first byte plus
                    // the TLS handshake. Peeking first lets early-EOF probes
                    // return `Ok(None)` silently instead of counting as
                    // handshake errors.
                    let run = async {
                        let mut first = [0u8; 1];
                        match tcp_stream.peek(&mut first).await {
                            Ok(0) => Ok(None),
                            Ok(_) => {
                                let acceptor = self.config.tls_acceptor();
                                let stream = tls_handshake(acceptor, tcp_stream, listener).await?;
                                Ok(Some(AcceptedTcpStream::tracked(
                                    Either::Left(stream),
                                    listener,
                                    "tls",
                                )))
                            }
                            Err(e) => Err(Error::Io(e)),
                        }
                    };
                    with_handshake_timeout(run, listener).await
                }
                TlsEnforcement::Optional => {
                    // Sniff the first byte without imposing the TLS handshake
                    // timeout on idle plaintext connections (e.g. pre-opened
                    // client pools), matching `TlsMode::Off` behaviour. Once
                    // `0x16` (TLS record header) arrives, bound the handshake
                    // by `TLS_NEGOTIATION_TIMEOUT`.
                    let mut first = [0u8; 1];
                    match tcp_stream.peek(&mut first).await {
                        Ok(0) => Ok(None),
                        Ok(_) if first[0] == 0x16 => {
                            // Resolve the acceptor only once TLS is confirmed so
                            // plaintext traffic never touches the ArcSwap and an
                            // idle-then-TLS peer gets the freshest certificate.
                            let acceptor = self.config.tls_acceptor();
                            let run = async {
                                let stream = tls_handshake(acceptor, tcp_stream, listener).await?;
                                Ok(Some(AcceptedTcpStream::tracked(
                                    Either::Left(stream),
                                    listener,
                                    "tls",
                                )))
                            };
                            with_handshake_timeout(run, listener).await
                        }
                        Ok(_) => {
                            counter!(
                                TLS_CONNECTIONS_TOTAL,
                                "listener" => listener,
                                "transport" => "plaintext"
                            )
                            .increment(1);
                            Ok(Some(AcceptedTcpStream::tracked(
                                Either::Right(tcp_stream),
                                listener,
                                "plaintext",
                            )))
                        }
                        Err(e) => Err(Error::Io(e)),
                    }
                }
            }
        };

        tokio::select! {
            biased;
            () = cancel => Ok(None),
            result = negotiate => result,
        }
    }
}

/// Convenience helper for listeners where TLS is optional: passes `tcp_stream`
/// through untouched when `acceptor` is `None` (no sniff, no metrics).
pub async fn accept_tcp_transport(
    tcp_stream: TcpStream,
    acceptor: Option<&TcpTlsAcceptor>,
    cancel: impl Future<Output = ()>,
) -> Result<Option<AcceptedTcpStream>, Error> {
    match acceptor {
        Some(acceptor) => acceptor.accept(tcp_stream, cancel).await,
        None => Ok(Some(AcceptedTcpStream::passthrough(tcp_stream))),
    }
}

/// Negotiated inbound TCP stream (either TLS or plaintext). When accepted by a
/// [`TcpTlsAcceptor`], dropping this stream decrements [`TLS_ACTIVE_CONNECTIONS`].
pub struct AcceptedTcpStream {
    inner: Either<TlsStream<TcpStream>, TcpStream>,
    _active_guard: Option<ActiveConnectionGuard>,
}

impl AcceptedTcpStream {
    fn passthrough(stream: TcpStream) -> Self {
        Self {
            inner: Either::Right(stream),
            _active_guard: None,
        }
    }

    fn tracked(
        inner: Either<TlsStream<TcpStream>, TcpStream>,
        listener: &'static str,
        transport: &'static str,
    ) -> Self {
        gauge!(TLS_ACTIVE_CONNECTIONS, "listener" => listener, "transport" => transport)
            .increment(1.0);
        Self {
            inner,
            _active_guard: Some(ActiveConnectionGuard {
                listener,
                transport,
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn is_tls(&self) -> bool {
        matches!(self.inner, Either::Left(_))
    }
}

struct ActiveConnectionGuard {
    listener: &'static str,
    transport: &'static str,
}

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        gauge!(
            TLS_ACTIVE_CONNECTIONS,
            "listener" => self.listener,
            "transport" => self.transport
        )
        .decrement(1.0);
    }
}

impl AsyncRead for AcceptedTcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for AcceptedTcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

async fn with_handshake_timeout<T>(
    fut: impl Future<Output = Result<T, Error>>,
    listener: &'static str,
) -> Result<T, Error> {
    match tokio::time::timeout(TLS_NEGOTIATION_TIMEOUT, fut).await {
        Ok(result) => result,
        Err(_) => {
            counter!(TLS_HANDSHAKE_ERRORS_TOTAL, "listener" => listener, "reason" => "timeout")
                .increment(1);
            Err(Error::Io(io::Error::new(
                io::ErrorKind::TimedOut,
                "TLS negotiation timed out",
            )))
        }
    }
}

async fn tls_handshake(
    acceptor: tokio_rustls::TlsAcceptor,
    tcp_stream: TcpStream,
    listener: &'static str,
) -> Result<TlsStream<TcpStream>, Error> {
    match acceptor.accept(tcp_stream).await {
        Ok(stream) => {
            record_handshake(listener, stream.get_ref().1);
            counter!(TLS_CONNECTIONS_TOTAL, "listener" => listener, "transport" => "tls")
                .increment(1);
            Ok(stream)
        }
        Err(e) => {
            counter!(TLS_HANDSHAKE_ERRORS_TOTAL, "listener" => listener, "reason" => "handshake")
                .increment(1);
            Err(Error::Io(e))
        }
    }
}

/// Metric label for the negotiated key exchange group. TLS 1.2 session
/// resumption negotiates no group; reporting `"none"` avoids panicking.
fn kx_group_label(group: Option<&dyn SupportedKxGroup>) -> String {
    group
        .map(|group| format!("{:?}", group.name()))
        .unwrap_or_else(|| "none".to_owned())
}

fn record_handshake(listener: &'static str, connection: &ServerConnection) {
    let protocol_version = match connection.protocol_version() {
        Some(rustls::ProtocolVersion::TLSv1_3) => "tls1.3",
        Some(rustls::ProtocolVersion::TLSv1_2) => "tls1.2",
        _ => "unknown",
    };
    let kx_group = kx_group_label(connection.negotiated_key_exchange_group());
    counter!(
        TLS_HANDSHAKES_TOTAL,
        "listener" => listener,
        "protocol_version" => protocol_version,
        "kx_group" => kx_group,
    )
    .increment(1);
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use rustls::pki_types::ServerName;
    use rustls::pki_types::pem::PemObject;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio_rustls::TlsConnector;

    use super::*;
    use crate::network::tls::{PROTOCOL_VERSIONS, ServerTlsSpec, TlsServerConfig, crypto_provider};

    fn write_test_pki(dir: &Path) {
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let ca = rcgen::CertifiedIssuer::self_signed(ca_params, ca_key).unwrap();

        let leaf_params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        let leaf_key = rcgen::KeyPair::generate().unwrap();
        let leaf = leaf_params.signed_by(&leaf_key, &ca).unwrap();

        std::fs::write(dir.join("ca.pem"), ca.pem()).unwrap();
        std::fs::write(dir.join("cert.pem"), leaf.pem()).unwrap();
        std::fs::write(dir.join("key.pem"), leaf_key.serialize_pem()).unwrap();
    }

    fn test_acceptor(dir: &Path, enforcement: TlsEnforcement) -> TcpTlsAcceptor {
        let spec = ServerTlsSpec {
            listener: "test",
            cert_file: dir.join("cert.pem"),
            key_file: dir.join("key.pem"),
            ca_files: vec![dir.join("ca.pem")],
            require_client_auth: false,
            allowed_subject_names: Vec::new(),
            refresh_interval: Duration::from_secs(60),
            alpn_protocols: vec![b"h2".to_vec(), b"http/1.1".to_vec()],
            min_version: restate_types::config::TlsVersion::default(),
        };
        let (server, _reloader) = TlsServerConfig::from_spec(spec).unwrap();
        TcpTlsAcceptor::new(server, enforcement)
    }

    fn test_client_config(dir: &Path) -> rustls::ClientConfig {
        let mut roots = rustls::RootCertStore::empty();
        for cert in rustls::pki_types::CertificateDer::pem_file_iter(dir.join("ca.pem")).unwrap() {
            roots.add(cert.unwrap()).unwrap();
        }
        rustls::ClientConfig::builder_with_provider(Arc::new(crypto_provider()))
            .with_protocol_versions(PROTOCOL_VERSIONS)
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth()
    }

    async fn spawn_accept(
        acceptor: Option<TcpTlsAcceptor>,
    ) -> (
        std::net::SocketAddr,
        tokio::task::JoinHandle<Result<Option<AcceptedTcpStream>, Error>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            accept_tcp_transport(stream, acceptor.as_ref(), std::future::pending()).await
        });
        (addr, handle)
    }

    #[tokio::test]
    async fn optional_mode_handles_tls_plaintext_and_early_eof() {
        let dir = restate_test_util::tempdir().unwrap();
        write_test_pki(dir.path());
        let acceptor = test_acceptor(dir.path(), TlsEnforcement::Optional);

        // TLS connection succeeds and echoes payload.
        let (addr, server_handle) = spawn_accept(Some(acceptor.clone())).await;
        let connector = TlsConnector::from(Arc::new(test_client_config(dir.path())));
        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut client = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        let mut server_stream = server_handle.await.unwrap().unwrap().unwrap();
        assert!(server_stream.is_tls());
        client.write_all(b"ping").await.unwrap();
        let mut buf = [0u8; 4];
        server_stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");

        // Plaintext HTTP passes through untouched.
        let (addr, server_handle) = spawn_accept(Some(acceptor.clone())).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        let mut server_stream = server_handle.await.unwrap().unwrap().unwrap();
        assert!(!server_stream.is_tls());
        let mut got = [0u8; 4];
        server_stream.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"GET ");

        // Early EOF returns Ok(None) cleanly.
        let (addr, server_handle) = spawn_accept(Some(acceptor)).await;
        drop(TcpStream::connect(addr).await.unwrap());
        assert!(server_handle.await.unwrap().unwrap().is_none());
    }

    #[tokio::test]
    async fn required_mode_rejects_plaintext_and_treats_early_eof_cleanly() {
        let dir = restate_test_util::tempdir().unwrap();
        write_test_pki(dir.path());
        let acceptor = test_acceptor(dir.path(), TlsEnforcement::Required);

        // Plaintext is rejected.
        let (addr, server_handle) = spawn_accept(Some(acceptor.clone())).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        assert!(server_handle.await.unwrap().is_err());

        // TCP-connect health probe (immediate EOF) returns Ok(None), not an error.
        let (addr, server_handle) = spawn_accept(Some(acceptor)).await;
        drop(TcpStream::connect(addr).await.unwrap());
        assert!(server_handle.await.unwrap().unwrap().is_none());
    }

    #[tokio::test]
    async fn idle_plaintext_survives_past_tls_timeout_while_stalled_tls_times_out() {
        let dir = restate_test_util::tempdir().unwrap();
        write_test_pki(dir.path());
        let optional = test_acceptor(dir.path(), TlsEnforcement::Optional);
        let required = test_acceptor(dir.path(), TlsEnforcement::Required);

        tokio::time::pause();

        // Optional mode: idle plaintext connection stays open past 15s, then serves HTTP.
        let (addr, server_handle) = spawn_accept(Some(optional.clone())).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        tokio::time::advance(TLS_NEGOTIATION_TIMEOUT + Duration::from_secs(5)).await;
        tokio::task::yield_now().await;
        assert!(!server_handle.is_finished());
        client.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        let stream = server_handle.await.unwrap().unwrap().unwrap();
        assert!(!stream.is_tls());

        // Optional mode: peer sends 0x16 (ClientHello start) and stalls -> times out at 15s.
        let (addr, server_handle) = spawn_accept(Some(optional)).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(&[0x16, 0x03, 0x01]).await.unwrap();
        tokio::time::advance(TLS_NEGOTIATION_TIMEOUT - Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert!(!server_handle.is_finished());
        tokio::time::advance(Duration::from_millis(2)).await;
        let err = server_handle.await.unwrap().err().unwrap();
        assert!(matches!(err, Error::Io(ref io) if io.kind() == io::ErrorKind::TimedOut));

        // Required mode: 0-byte stalled peer times out at 15s.
        let (addr, server_handle) = spawn_accept(Some(required)).await;
        let _client = TcpStream::connect(addr).await.unwrap();
        tokio::time::advance(TLS_NEGOTIATION_TIMEOUT - Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert!(!server_handle.is_finished());
        tokio::time::advance(Duration::from_millis(2)).await;
        let err = server_handle.await.unwrap().err().unwrap();
        assert!(matches!(err, Error::Io(ref io) if io.kind() == io::ErrorKind::TimedOut));
    }

    #[tokio::test]
    async fn cancellation_aborts_pending_negotiation() {
        let dir = restate_test_util::tempdir().unwrap();
        write_test_pki(dir.path());
        let acceptor = test_acceptor(dir.path(), TlsEnforcement::Required);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let server_handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            acceptor
                .accept(stream, async move {
                    let _ = rx.await;
                })
                .await
        });

        let _stalled = TcpStream::connect(addr).await.unwrap();
        let _ = tx.send(());
        assert!(server_handle.await.unwrap().unwrap().is_none());
    }

    #[test]
    fn from_mode_makes_off_unrepresentable() {
        let dir = restate_test_util::tempdir().unwrap();
        write_test_pki(dir.path());
        let spec = ServerTlsSpec {
            listener: "test",
            cert_file: dir.path().join("cert.pem"),
            key_file: dir.path().join("key.pem"),
            ca_files: Vec::new(),
            require_client_auth: false,
            allowed_subject_names: Vec::new(),
            refresh_interval: Duration::from_secs(60),
            alpn_protocols: vec![b"h2".to_vec()],
            min_version: restate_types::config::TlsVersion::default(),
        };
        let (server, _) = TlsServerConfig::from_spec(spec).unwrap();
        assert!(TcpTlsAcceptor::from_mode(server.clone(), TlsMode::Off).is_none());
        assert_eq!(
            TcpTlsAcceptor::from_mode(server.clone(), TlsMode::Allow)
                .unwrap()
                .enforcement(),
            TlsEnforcement::Optional
        );
        assert_eq!(
            TcpTlsAcceptor::from_mode(server.clone(), TlsMode::Prefer)
                .unwrap()
                .enforcement(),
            TlsEnforcement::Optional
        );
        assert_eq!(
            TcpTlsAcceptor::from_mode(server, TlsMode::Require)
                .unwrap()
                .enforcement(),
            TlsEnforcement::Required
        );
    }

    #[test]
    fn kx_group_label_handles_resumed_and_named_groups() {
        assert_eq!(kx_group_label(None), "none");
        assert_eq!(
            kx_group_label(Some(rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768)),
            "X25519MLKEM768"
        );
    }

    mod prop_tests {
        use std::sync::atomic::{AtomicI64, Ordering};

        use proptest::prelude::*;

        use super::*;

        /// Generates empty streams, TLS-prefixed (`0x16`) corrupt/truncated frames,
        /// and arbitrary non-TLS plaintext payloads.
        fn client_payload() -> impl Strategy<Value = Vec<u8>> {
            prop_oneof![
                Just(Vec::new()),
                proptest::collection::vec(any::<u8>(), 0..48).prop_map(|mut tail| {
                    let mut v = vec![0x16u8];
                    v.append(&mut tail);
                    v
                }),
                proptest::collection::vec(any::<u8>(), 1..64)
                    .prop_filter("non-TLS first byte", |v| v[0] != 0x16),
            ]
        }

        #[test]
        fn acceptor_preserves_framing_and_classifies_arbitrary_prefixes() {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let dir = restate_test_util::tempdir().unwrap();
            write_test_pki(dir.path());
            let optional = test_acceptor(dir.path(), TlsEnforcement::Optional);
            let required = test_acceptor(dir.path(), TlsEnforcement::Required);

            let (opt_listener, req_listener) = rt.block_on(async {
                (
                    TcpListener::bind("127.0.0.1:0").await.unwrap(),
                    TcpListener::bind("127.0.0.1:0").await.unwrap(),
                )
            });
            let opt_addr = opt_listener.local_addr().unwrap();
            let req_addr = req_listener.local_addr().unwrap();

            let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
                cases: 96,
                failure_persistence: None,
                ..ProptestConfig::default()
            });
            runner
                .run(&client_payload(), |payload| {
                    rt.block_on(async {
                        // Optional mode
                        let client = async {
                            let mut c = TcpStream::connect(opt_addr).await.unwrap();
                            if !payload.is_empty() {
                                c.write_all(&payload).await.unwrap();
                            }
                            c.shutdown().await.unwrap();
                        };
                        let server = async {
                            let (s, _) = opt_listener.accept().await.unwrap();
                            optional.accept(s, std::future::pending()).await
                        };
                        let (_, opt_res) = tokio::join!(client, server);

                        if payload.is_empty() {
                            prop_assert!(matches!(opt_res, Ok(None)));
                        } else if payload[0] == 0x16 {
                            // Corrupt/truncated TLS record must fail handshake, never fall back to plaintext.
                            prop_assert!(opt_res.is_err());
                        } else {
                            let mut stream = opt_res
                                .expect("plaintext must succeed in Optional mode")
                                .expect("non-empty plaintext must return a stream");
                            prop_assert!(!stream.is_tls());
                            let mut received = Vec::new();
                            stream.read_to_end(&mut received).await.unwrap();
                            prop_assert_eq!(received, payload.clone());
                        }

                        // Required mode
                        let client = async {
                            let mut c = TcpStream::connect(req_addr).await.unwrap();
                            if !payload.is_empty() {
                                c.write_all(&payload).await.unwrap();
                            }
                            c.shutdown().await.unwrap();
                        };
                        let server = async {
                            let (s, _) = req_listener.accept().await.unwrap();
                            required.accept(s, std::future::pending()).await
                        };
                        let (_, req_res) = tokio::join!(client, server);

                        if payload.is_empty() {
                            // Early EOF (e.g. TCP health probe) is cleanly Ok(None) in all modes.
                            prop_assert!(matches!(req_res, Ok(None)));
                        } else {
                            // Non-TLS or truncated/corrupt 0x16 must fail in Required mode.
                            prop_assert!(req_res.is_err());
                        }
                        Ok(())
                    })
                })
                .unwrap();
        }

        /// Scoped recorder checking that `TLS_ACTIVE_CONNECTIONS` stays balanced across
        /// mixed TLS, plaintext, early-EOF, and failing handshakes.
        #[test]
        fn active_connection_gauge_returns_to_zero_after_mixed_connections() {
            struct ActiveGaugeRecorder {
                active: Arc<AtomicI64>,
            }
            struct ActiveGauge(Arc<AtomicI64>);
            impl metrics::GaugeFn for ActiveGauge {
                fn increment(&self, value: f64) {
                    self.0.fetch_add(value as i64, Ordering::SeqCst);
                }
                fn decrement(&self, value: f64) {
                    self.0.fetch_sub(value as i64, Ordering::SeqCst);
                }
                fn set(&self, _value: f64) {}
            }
            impl metrics::Recorder for ActiveGaugeRecorder {
                fn describe_counter(
                    &self,
                    _: metrics::KeyName,
                    _: Option<metrics::Unit>,
                    _: metrics::SharedString,
                ) {
                }
                fn describe_gauge(
                    &self,
                    _: metrics::KeyName,
                    _: Option<metrics::Unit>,
                    _: metrics::SharedString,
                ) {
                }
                fn describe_histogram(
                    &self,
                    _: metrics::KeyName,
                    _: Option<metrics::Unit>,
                    _: metrics::SharedString,
                ) {
                }
                fn register_counter(
                    &self,
                    _: &metrics::Key,
                    _: &metrics::Metadata<'_>,
                ) -> metrics::Counter {
                    metrics::Counter::noop()
                }
                fn register_gauge(
                    &self,
                    key: &metrics::Key,
                    _: &metrics::Metadata<'_>,
                ) -> metrics::Gauge {
                    if key.name() == TLS_ACTIVE_CONNECTIONS {
                        metrics::Gauge::from_arc(Arc::new(ActiveGauge(Arc::clone(&self.active))))
                    } else {
                        metrics::Gauge::noop()
                    }
                }
                fn register_histogram(
                    &self,
                    _: &metrics::Key,
                    _: &metrics::Metadata<'_>,
                ) -> metrics::Histogram {
                    metrics::Histogram::noop()
                }
            }

            let active = Arc::new(AtomicI64::new(0));
            let recorder = ActiveGaugeRecorder {
                active: Arc::clone(&active),
            };
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let dir = restate_test_util::tempdir().unwrap();
            write_test_pki(dir.path());
            let acceptor = test_acceptor(dir.path(), TlsEnforcement::Optional);
            let client_cfg = Arc::new(test_client_config(dir.path()));

            metrics::with_local_recorder(&recorder, || {
                rt.block_on(async {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let addr = listener.local_addr().unwrap();
                    let mut live_streams = Vec::new();

                    // 1. Valid TLS connection -> active = 1
                    let connector = TlsConnector::from(client_cfg);
                    let (c_res, s_res) = tokio::join!(
                        async {
                            let tcp = TcpStream::connect(addr).await.unwrap();
                            connector
                                .connect(ServerName::try_from("localhost").unwrap(), tcp)
                                .await
                                .unwrap()
                        },
                        async {
                            let (s, _) = listener.accept().await.unwrap();
                            acceptor.accept(s, std::future::pending()).await.unwrap()
                        }
                    );
                    let _tls_client = c_res;
                    live_streams.push(s_res.unwrap());
                    assert_eq!(active.load(Ordering::SeqCst), 1);

                    // 2. Valid plaintext connection -> active = 2
                    let (mut p_client, s_res) = tokio::join!(
                        async {
                            let mut c = TcpStream::connect(addr).await.unwrap();
                            c.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
                            c
                        },
                        async {
                            let (s, _) = listener.accept().await.unwrap();
                            acceptor.accept(s, std::future::pending()).await.unwrap()
                        }
                    );
                    let _ = p_client.shutdown().await;
                    live_streams.push(s_res.unwrap());
                    assert_eq!(active.load(Ordering::SeqCst), 2);

                    // 3. Early EOF -> active stays 2
                    let (_, s_res) = tokio::join!(
                        async { drop(TcpStream::connect(addr).await.unwrap()) },
                        async {
                            let (s, _) = listener.accept().await.unwrap();
                            acceptor.accept(s, std::future::pending()).await.unwrap()
                        }
                    );
                    assert!(s_res.is_none());
                    assert_eq!(active.load(Ordering::SeqCst), 2);

                    // 4. Corrupt 0x16 handshake -> fails, active stays 2
                    let (_, s_res) = tokio::join!(
                        async {
                            let mut c = TcpStream::connect(addr).await.unwrap();
                            c.write_all(&[0x16, 0x03, 0x01, 0xff]).await.unwrap();
                            c.shutdown().await.unwrap();
                        },
                        async {
                            let (s, _) = listener.accept().await.unwrap();
                            acceptor.accept(s, std::future::pending()).await
                        }
                    );
                    assert!(s_res.is_err());
                    assert_eq!(active.load(Ordering::SeqCst), 2);

                    // Dropping all accepted streams must bring active back to 0.
                    drop(live_streams);
                    assert_eq!(active.load(Ordering::SeqCst), 0);
                });
            });
        }
    }
}

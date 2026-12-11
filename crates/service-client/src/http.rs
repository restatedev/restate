// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error;
use std::fmt;
use std::fmt::Debug;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::Bytes;
use futures::FutureExt;
use futures::future::{self, Either};
use http::Version;
use http_body_util::{BodyExt, Either as EitherBody};
use hyper::body::{Body, Incoming};
use hyper::http::HeaderValue;
use hyper::http::uri::PathAndQuery;
use hyper::{HeaderMap, Method, Request, Response, Uri};
use hyper_rustls::{ConfigBuilderExt, HttpsConnector};
use hyper_util::client::legacy::connect::HttpConnector;
use rustls::{ClientConfig, KeyLogFile, RootCertStore};
use tower::Layer;

use restate_core::network::tls::{crypto_provider, load_certs_from_file, protocol_versions};
use restate_types::config::{HttpOptions, TlsVersion};

use crate::BuildError;

use crate::pool::conn::PermittedRecvStream;
use crate::pool::tls::TlsConnector;
use crate::pool::{self, Pool, TcpConnector};
use crate::utils::ErrorExt;

use super::proxy::ProxyConnector;

type ProxiedHttpsConnector = ProxyConnector<HttpsConnector<HttpConnector>>;

static TLS_CLIENT_CONFIG: LazyLock<ClientConfig> = LazyLock::new(|| {
    // Use Restate's post-quantum TLS crypto policy explicitly, so that this client does not
    // depend on a process-wide rustls default provider being installed.
    let mut builder = ClientConfig::builder_with_provider(Arc::new(
        restate_core::network::tls::crypto_provider(),
    ))
    .with_protocol_versions(restate_core::network::tls::PROTOCOL_VERSIONS)
    .expect("policy protocol versions are supported")
    .with_native_roots()
    .expect("Can load native certificates")
    .with_no_client_auth();
    builder.dangerous().cfg.key_log = Arc::new(KeyLogFile::new());
    builder
});

// TODO
//  for the time being we use BoxBody here to simplify the migration to hyper 1.0.
//  We should consider replacing this with some concrete type that makes sense.
type BoxError = Box<dyn Error + Send + Sync + 'static>;
type BoxBody = http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>;

#[derive(Clone)]
pub struct HttpClient {
    /// Client used for HTTPS as long as HTTP1.1 or HTTP2 was not specifically requested.
    /// All HTTP versions are possible.
    alpn_client: hyper_util::client::legacy::Client<ProxiedHttpsConnector, BoxBody>,

    /// Client when HTTP1.1 was specifically requested - even if the ALPN advertises
    /// h2, we will not use it.
    h1_client: hyper_util::client::legacy::Client<ProxiedHttpsConnector, BoxBody>,

    /// Client when HTTP2 was specifically requested. Uses the custom [`pool::Pool`]
    h2_pool: Pool<ProxyConnector<TlsConnector<TcpConnector>>>,
}

fn build_tls_client_config(options: &HttpOptions) -> Result<ClientConfig, BuildError> {
    options
        .validate_tls()
        .map_err(|e| BuildError::TlsConfig(e.to_string()))?;

    if options.tls_ca_files.is_empty()
        && options.tls_use_system_roots
        && options.tls_min_version == TlsVersion::V1_2
    {
        return Ok(TLS_CLIENT_CONFIG.clone());
    }

    let mut roots = RootCertStore::empty();
    if options.tls_use_system_roots {
        let native = rustls_native_certs::load_native_certs();
        if native.certs.is_empty() && !native.errors.is_empty() {
            return Err(BuildError::TlsConfig(format!(
                "Failed to load system root certificates: {:?}",
                native.errors
            )));
        }
        let (_added, _ignored) = roots.add_parsable_certificates(native.certs);
    }
    for path in &options.tls_ca_files {
        for cert in load_certs_from_file(path).map_err(|e| BuildError::TlsConfig(e.to_string()))? {
            roots.add(cert).map_err(|err| {
                BuildError::TlsConfig(format!(
                    "Failed to add CA certificate from '{}': {err}",
                    path.display()
                ))
            })?;
        }
    }

    let mut config = ClientConfig::builder_with_provider(Arc::new(crypto_provider()))
        .with_protocol_versions(protocol_versions(options.tls_min_version))
        .expect("policy protocol versions are supported")
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.key_log = Arc::new(KeyLogFile::new());
    Ok(config)
}

impl HttpClient {
    pub fn from_options(options: &HttpOptions) -> Result<HttpClient, BuildError> {
        let tls_config = build_tls_client_config(options)?;
        let mut builder =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::default());
        builder.timer(hyper_util::rt::TokioTimer::default());

        let keep_alive_interval: Duration = options
            .http_keep_alive_options
            .http2_keep_alive_interval
            .into();
        let keep_alive_interval = if keep_alive_interval == Duration::ZERO {
            None
        } else {
            Some(keep_alive_interval)
        };

        builder
            .http2_initial_max_send_streams(
                options
                    .http2_initial_max_send_streams
                    .map(|v| v.get() as usize),
            )
            .http2_adaptive_window(true)
            .http2_keep_alive_timeout(
                options
                    .http_keep_alive_options
                    .http2_keep_alive_timeout
                    .into(),
            )
            .http2_keep_alive_interval(keep_alive_interval);

        let mut http_connector = HttpConnector::new();
        http_connector.enforce_http(false);
        http_connector.set_nodelay(true);
        http_connector.set_connect_timeout(Some(options.connect_timeout.into()));

        let https_alpn_connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls_config.clone())
            .https_or_http()
            .enable_http1()
            .enable_http2()
            .wrap_connector(http_connector.clone());

        let https_h1_connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls_config.clone())
            .https_or_http()
            .enable_http1()
            .wrap_connector(http_connector.clone());

        let h2_pool = {
            // Use the connect_timeout as tls handshake timeout should be okay
            let connector =
                pool::tls::TlsConnectorLayer::new(tls_config, options.connect_timeout.into())
                    .layer(pool::TcpConnector::new(options.connect_timeout.into()));

            let connector = ProxyConnector::new(
                options.http_proxy.clone(),
                options.no_proxy.clone(),
                connector,
            );

            let builder = pool::PoolBuilder::default()
                .keep_alive_interval(keep_alive_interval)
                .keep_alive_timeout(
                    options
                        .http_keep_alive_options
                        .http2_keep_alive_timeout
                        .into(),
                )
                .keep_alive_interval_jitter(options.http_keep_alive_options.http2_keep_alive_jitter)
                .streams_per_connection_limit(options.http2_streams_per_connection_limit)
                .initial_stream_window_size(options.initial_stream_window_size())
                .initial_connection_window_size(options.initial_connection_window_size())
                .max_frame_size(options.max_frame_size())
                .data_frame_budget(options.data_frame_budget())
                .idle_connection_timeout(if options.http2_idle_connection_timeout.is_zero() {
                    None
                } else {
                    Some(options.http2_idle_connection_timeout.into())
                })
                .max_connection_age(options.http2_max_connection_age())
                .max_connection_age_jitter(options.http2_max_connection_age_jitter);

            let builder = match options.http2_initial_max_send_streams {
                Some(value) => builder.initial_max_send_streams(value),
                None => builder,
            };

            builder.build(connector)
        };

        Ok(HttpClient {
            alpn_client: builder.clone().build::<_, BoxBody>(ProxyConnector::new(
                options.http_proxy.clone(),
                options.no_proxy.clone(),
                https_alpn_connector,
            )),
            h1_client: builder.clone().build::<_, BoxBody>(ProxyConnector::new(
                options.http_proxy.clone(),
                options.no_proxy.clone(),
                https_h1_connector,
            )),
            h2_pool,
        })
    }

    fn build_request<B>(
        uri: Uri,
        version: Option<Version>,
        body: B,
        method: Method,
        path_and_query: PathAndQuery,
        headers: HeaderMap<HeaderValue>,
    ) -> Result<Request<BoxBody>, http::Error>
    where
        B: Body<Data = Bytes> + Send + Sized + 'static,
        <B as Body>::Error: Error + Send + Sync + 'static,
    {
        let mut uri_parts = uri.into_parts();
        uri_parts.path_and_query = Some(path_and_query);

        let mut http_request_builder = Request::builder()
            .method(method)
            .uri(Uri::from_parts(uri_parts)?);

        for (header, value) in headers.iter() {
            http_request_builder = http_request_builder.header(header, value)
        }

        if let Some(version) = version {
            http_request_builder = http_request_builder.version(version);
        }

        http_request_builder.body(BoxBody::new(body.map_err(|e| e.into())))
    }

    pub fn request<B>(
        &self,
        uri: Uri,
        version: Option<Version>,
        method: Method,
        body: B,
        path: PathAndQuery,
        headers: HeaderMap<HeaderValue>,
    ) -> impl Future<Output = Result<Response<ResponseBody>, HttpError>> + Send + 'static
    where
        B: Body<Data = Bytes> + Send + Sized + 'static,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        match join_path(&uri, &path) {
            Ok(path_and_query) => self
                .send(uri, version, method, body, path_and_query, headers)
                .left_future(),
            Err(err) => future::ready(Err(http::Error::from(err).into())).right_future(),
        }
    }

    /// Sends a request to `uri` with its path and query replaced by `path_and_query`, which is
    /// expected to come from [`join_path`].
    pub(crate) fn send<B>(
        &self,
        uri: Uri,
        version: Option<Version>,
        method: Method,
        body: B,
        path_and_query: PathAndQuery,
        headers: HeaderMap<HeaderValue>,
    ) -> impl Future<Output = Result<Response<ResponseBody>, HttpError>> + Send + 'static
    where
        B: Body<Data = Bytes> + Send + Sized + 'static,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        let request = match Self::build_request(uri, version, body, method, path_and_query, headers)
        {
            Ok(request) => request,
            Err(err) => return future::ready(Err(err.into())).right_future(),
        };

        let fut = match version {
            // version is set to http1.1 when use_http1.1 is set
            Some(Version::HTTP_11) => ResponseMapper {
                fut: self.h1_client.request(request),
            }
            .left_future(),
            // version is set to http2 for cleartext urls when use_http1.1 is not set
            Some(Version::HTTP_2) => ResponseMapper {
                fut: self.h2_pool.request(request),
            }
            .right_future(),
            // version is currently set to none for https urls when use_http1.1 is not set
            // Note: the version is only set to None during `discovery` phase where we are
            // not sure about which version is supported yet. After that, all "service" calls
            // for `bidi-stream` lands on h2 pool.
            None => ResponseMapper {
                fut: self.alpn_client.request(request),
            }
            .left_future(),
            // nothing currently sets a different version, but the alpn client is a sensible default
            Some(_) => ResponseMapper {
                fut: self.alpn_client.request(request),
            }
            .left_future(),
        };

        Either::Left(fut)
    }
}

/// The path and query a request for `path`, relative to the deployment at `base`, is sent to.
///
/// A base without a path is replaced by `path`, query included. Otherwise `path` is appended to the
/// base path, and the base query is kept while the query of `path` is dropped.
pub(crate) fn join_path(
    base: &Uri,
    path: &PathAndQuery,
) -> Result<PathAndQuery, http::uri::InvalidUri> {
    let Some(base) = base.path_and_query() else {
        return Ok(path.clone());
    };
    let joined = format!(
        "{}/{}",
        base.path().trim_suffix('/'),
        path.path().trim_prefix('/'),
    );
    match base.query() {
        Some(query) => format!("{joined}?{query}").try_into(),
        None => joined.try_into(),
    }
}

#[pin_project::pin_project]
struct ResponseMapper<F, B, E>
where
    F: Future<Output = Result<Response<B>, E>>,
    E: Into<HttpError>,
    B: Into<ResponseBody>,
{
    #[pin]
    fut: F,
}

impl<F, B, E> Future for ResponseMapper<F, B, E>
where
    F: Future<Output = Result<Response<B>, E>>,
    E: Into<HttpError>,
    B: Into<ResponseBody>,
{
    type Output = Result<Response<ResponseBody>, HttpError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let result = ready!(self.project().fut.poll(cx))
            .map_err(Into::into)
            .map(|response| response.map(Into::into));

        Poll::Ready(result)
    }
}

/// A wrapper around [`http_body_util::Either`] to hide
/// type complexity for higher layer
pub struct ResponseBody {
    inner: EitherBody<Incoming, PermittedRecvStream>,
}

impl From<Incoming> for ResponseBody {
    fn from(value: Incoming) -> Self {
        Self {
            inner: EitherBody::Left(value),
        }
    }
}

impl From<PermittedRecvStream> for ResponseBody {
    fn from(value: PermittedRecvStream) -> Self {
        Self {
            inner: EitherBody::Right(value),
        }
    }
}

impl Body for ResponseBody {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let inner = Pin::new(&mut self.inner);
        inner.poll_frame(cx)
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum HttpError {
    #[error(transparent)]
    Http(#[from] http::Error),
    #[error("server possibly supports only HTTP1.1, consider discovery with --use-http1.1.")]
    PossibleHTTP11Only,
    #[error("server possibly supports only HTTP/2, consider discovering without --use-http1.1.\nReason: {}", FormatHyperError(.0))]
    PossibleHTTP2Only(#[source] hyper_util::client::legacy::Error),
    #[error("unable to reach the remote endpoint.\nReason: {}", FormatHyperError(.0))]
    Connect(#[source] hyper_util::client::legacy::Error),
    #[error("{}", FormatHyperError(.0))]
    Hyper(#[source] hyper_util::client::legacy::Error),
    #[error("h2 pool connection error: {0}")]
    PoolError(pool::Error),
}

impl From<pool::Error> for HttpError {
    fn from(value: pool::Error) -> Self {
        match &value {
            pool::Error::H2(err)
                if let Some(reason) = err.reason()
                    && reason == h2::Reason::FRAME_SIZE_ERROR =>
            {
                HttpError::PossibleHTTP11Only
            }
            _ => HttpError::PoolError(value),
        }
    }
}

impl HttpError {
    /// Retryable errors are those which can be caused by transient faults and where
    /// retrying can succeed.
    pub fn is_retryable(&self) -> bool {
        match self {
            HttpError::Hyper(err) => err.is_retryable(),
            HttpError::Http(err) => err.is_retryable(),
            HttpError::PossibleHTTP11Only => false,
            HttpError::PossibleHTTP2Only(_) => false,
            HttpError::Connect(_) => true,
            HttpError::PoolError(_) => true,
        }
    }

    fn is_possible_h11_only_error(err: &hyper_util::client::legacy::Error) -> bool {
        // this is the error we see from the h2 lib when the server sends back an http1.1 response
        // to an http2 request. http2 is designed to start requests with what looks like an invalid
        // HTTP1.1 method, so typically 1.1 servers respond with a 40x, and the h2 client sees
        // this as an invalid frame.
        err.source()
            // Cause can either be h2 directly, or hyper::Error and then h2.
            .and_then(|err| {
                err.downcast_ref::<h2::Error>().or_else(|| {
                    err.downcast_ref::<hyper::Error>()
                        .and_then(|e| e.source())
                        .and_then(|err| err.downcast_ref::<h2::Error>())
                })
            })
            .and_then(|err| err.reason())
            == Some(h2::Reason::FRAME_SIZE_ERROR)
    }

    fn is_possible_h2_only_error(err: &hyper_util::client::legacy::Error) -> bool {
        // This is a reasonably fuzzy check to figure out if the user passed --http1.1-only when doing discovery,
        // but the service supports only HTTP/2
        err.source()
            .and_then(|err| err.downcast_ref::<hyper::Error>())
            .map(|err| {
                use std::fmt::Write;

                // Write dance to avoid allocating strings for matching the specific error string below.
                //  Unfortunately there's no other way to match this error from hyper APIs :(
                struct Matcher(bool);
                impl Write for Matcher {
                    fn write_str(&mut self, s: &str) -> fmt::Result {
                        if s == "invalid HTTP version parsed" {
                            self.0 = true;
                        }
                        Ok(())
                    }
                }

                let mut matcher = Matcher(false);
                let _ = write!(&mut matcher, "{err}");
                matcher.0
            })
            .unwrap_or(false)
    }
}

impl From<hyper_util::client::legacy::Error> for HttpError {
    fn from(err: hyper_util::client::legacy::Error) -> Self {
        if Self::is_possible_h11_only_error(&err) {
            Self::PossibleHTTP11Only
        } else if Self::is_possible_h2_only_error(&err) {
            Self::PossibleHTTP2Only(err)
        } else if err.is_connect() {
            Self::Connect(err)
        } else {
            Self::Hyper(err)
        }
    }
}

struct FormatHyperError<'a>(&'a hyper_util::client::legacy::Error);

impl fmt::Display for FormatHyperError<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)?;
        let mut source = self.0.source();
        while let Some(err) = source {
            write!(f, " caused by: {err}")?;
            source = err.source();
        }

        Ok(())
    }
}

#[cfg(test)]
mod tls_tests {
    use std::sync::Arc;

    use rustls::pki_types::ServerName;
    use rustls::{
        ClientConnection, ConnectionCommon, ProtocolVersion, ServerConfig, ServerConnection,
    };

    use restate_core::network::tls::{crypto_provider, protocol_versions};
    use restate_types::config::{HttpOptions, TlsVersion};

    use super::{TLS_CLIENT_CONFIG, build_tls_client_config};

    /// A rustls client sends a key share only for its first group, so this decides whether calls
    /// to deployments and through Restate Cloud tunnels use post-quantum key exchange.
    #[test]
    fn tls_client_offers_hybrid_ml_kem_first() {
        assert_eq!(
            TLS_CLIENT_CONFIG.crypto_provider().kx_groups[0].name(),
            rustls::NamedGroup::X25519MLKEM768
        );
    }

    fn run_handshake(
        client_config: rustls::ClientConfig,
        server_config: ServerConfig,
    ) -> Result<Option<ProtocolVersion>, rustls::Error> {
        let mut client = ClientConnection::new(
            Arc::new(client_config),
            ServerName::try_from("localhost").unwrap(),
        )?;
        let mut server = ServerConnection::new(Arc::new(server_config))?;
        fn transfer(
            from: &mut ConnectionCommon<impl rustls::SideData>,
            to: &mut ConnectionCommon<impl rustls::SideData>,
        ) -> Result<(), rustls::Error> {
            let mut buf = Vec::new();
            while from.wants_write() {
                from.write_tls(&mut buf).unwrap();
            }
            let mut slice = buf.as_slice();
            while !slice.is_empty() {
                to.read_tls(&mut slice).unwrap();
            }
            to.process_new_packets()?;
            Ok(())
        }
        for _ in 0..16 {
            transfer(&mut client, &mut server)?;
            transfer(&mut server, &mut client)?;
            if !client.is_handshaking() && !server.is_handshaking() {
                return Ok(client.protocol_version());
            }
        }
        panic!("handshake stalled");
    }

    #[test]
    fn outbound_http_options_custom_ca_and_min_version() {
        let dir = tempfile::tempdir().unwrap();
        let make_ca_and_leaf = |name: &str| {
            let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            ca_params
                .distinguished_name
                .push(rcgen::DnType::CommonName, name);
            let ca_key = rcgen::KeyPair::generate().unwrap();
            let ca = rcgen::CertifiedIssuer::self_signed(ca_params, ca_key).unwrap();
            let leaf_params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
            let leaf_key = rcgen::KeyPair::generate().unwrap();
            let leaf = leaf_params.signed_by(&leaf_key, &ca).unwrap();
            (
                ca.pem(),
                leaf.der().clone(),
                rustls::pki_types::PrivateKeyDer::Pkcs8(
                    rustls::pki_types::PrivatePkcs8KeyDer::from(leaf_key.serialize_der()),
                ),
            )
        };

        let (ca_a_pem, leaf_a, key_a) = make_ca_and_leaf("ca-a");
        let (_ca_b_pem, leaf_b, key_b) = make_ca_and_leaf("ca-b");
        let ca_a_path = dir.path().join("ca-a.pem");
        std::fs::write(&ca_a_path, ca_a_pem).unwrap();

        // tls_use_system_roots = false with empty tls_ca_files is rejected upfront.
        let mut empty = HttpOptions::default();
        empty.tls_use_system_roots = false;
        assert!(build_tls_client_config(&empty).is_err());

        // Custom CA override trusts server A and rejects server B.
        let mut opts = HttpOptions::default();
        opts.tls_ca_files = vec![ca_a_path];
        opts.tls_use_system_roots = false;
        opts.tls_min_version = TlsVersion::V1_3;
        let client_cfg = build_tls_client_config(&opts).unwrap();

        let server_a = ServerConfig::builder_with_provider(Arc::new(crypto_provider()))
            .with_protocol_versions(protocol_versions(TlsVersion::V1_2))
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![leaf_a.clone()], key_a.clone_key())
            .unwrap();
        assert_eq!(
            run_handshake(client_cfg.clone(), server_a).unwrap(),
            Some(ProtocolVersion::TLSv1_3)
        );

        // Server signed by untrusted CA B fails.
        let server_b = ServerConfig::builder_with_provider(Arc::new(crypto_provider()))
            .with_protocol_versions(protocol_versions(TlsVersion::V1_3))
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![leaf_b], key_b)
            .unwrap();
        assert!(run_handshake(client_cfg.clone(), server_b).is_err());

        // TLS 1.2-only server signed by trusted CA A is rejected when tls_min_version is 1.3.
        let tls12_server_a = ServerConfig::builder_with_provider(Arc::new(crypto_provider()))
            .with_protocol_versions(&[&rustls::version::TLS12])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![leaf_a], key_a)
            .unwrap();
        assert!(run_handshake(client_cfg, tls12_server_a).is_err());
    }
}

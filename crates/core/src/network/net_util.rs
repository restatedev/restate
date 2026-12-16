// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use http::Uri;
use hyper::body::{Body, Incoming};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use hyper_util::server::graceful::GracefulShutdown;
use metrics::counter;
use rustls::crypto::SupportedKxGroup;
use rustls::pki_types::ServerName;
use rustls::server::ServerConnection;
use tokio::io::{self, AsyncRead, AsyncWrite};
use tokio::net::UnixStream;
use tokio::task::JoinHandle;
use tokio_util::either::Either;
use tonic::transport::{Channel, Endpoint};
use tower::Service;
use tracing::{Instrument, Span, debug, error_span, info, instrument, trace, warn};

use restate_types::config::{Configuration, TlsMode};
use restate_types::errors::GenericError;
use restate_types::net::address::{AdvertisedAddress, GrpcPort};
use restate_types::net::address::{ListenerPort, PeerNetAddress};
use restate_types::net::connect_opts::{CommonClientConnectionOptions, Http2FlowControl};
use restate_types::net::listener::Listeners;

use crate::metric_definitions::{
    TLS_CONNECTIONS_TOTAL, TLS_HANDSHAKE_ERRORS_TOTAL, TLS_HANDSHAKES_TOTAL,
};
use crate::network::tls::{TlsClientConfig, TlsServerConfig};
use crate::{ShutdownError, TaskCenter, TaskKind, cancellation_token, cancellation_watcher};

pub enum DNSResolution {
    // use whatever order getaddressinfo returns (http connector will use the first v4 and v6 ips it finds)
    Gai,
    // pick a single random v4 and v6 ip; useful where the record points to multiple distinct nodes
    Headless,
}

/// Derives the rustls server name for a fabric peer URI.
fn tls_server_name(uri: &Uri) -> Result<ServerName<'static>, String> {
    let host = uri
        .host()
        .ok_or_else(|| format!("fabric peer address '{uri}' has no host"))?;
    // URI hosts retain brackets around IPv6 addresses, while rustls
    // ServerName expects the unbracketed address.
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    ServerName::try_from(host.to_owned())
        .map_err(|_| format!("fabric peer host '{host}' is not a valid TLS server name"))
}

#[derive(Clone)]
struct ReloadingTlsConnector<C> {
    inner: C,
    tls_config: TlsClientConfig,
    server_name: Result<ServerName<'static>, String>,
    connect_timeout: Option<Duration>,
}

impl<C> ReloadingTlsConnector<C> {
    fn new(
        inner: C,
        uri: &Uri,
        tls_config: TlsClientConfig,
        connect_timeout: Option<Duration>,
    ) -> Self {
        Self {
            inner,
            tls_config,
            server_name: tls_server_name(uri),
            connect_timeout,
        }
    }
}

impl<C, IO> Service<Uri> for ReloadingTlsConnector<C>
where
    C: Service<Uri, Response = TokioIo<IO>> + Send + 'static,
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    C::Future: Send + 'static,
    C::Error: Into<GenericError>,
{
    type Response = TokioIo<tokio_rustls::client::TlsStream<IO>>;
    type Error = GenericError;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let connect = self.inner.call(uri);
        let tls_config = self.tls_config.clone();
        let server_name = self.server_name.clone();
        let connect_timeout = self.connect_timeout;

        Box::pin(async move {
            let connect = async move {
                let server_name = server_name.map_err(GenericError::from)?;
                let io = connect.await.map_err(Into::into)?;
                // Resolve the ArcSwap only after TCP connects, immediately
                // before the TLS handshake, so reconnects use the latest
                // materials.
                let io = tls_config
                    .tls_connector()
                    .connect(server_name, io.into_inner())
                    .await?;
                if io.get_ref().1.alpn_protocol() != Some(b"h2") {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "HTTP/2 was not negotiated",
                    )
                    .into());
                }
                Ok(TokioIo::new(io))
            };

            match connect_timeout {
                Some(timeout) => tokio::time::timeout(timeout, connect)
                    .await
                    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connection timed out"))?,
                None => connect.await,
            }
        })
    }
}

fn apply_http_options<R>(endpoint: &Endpoint, http: &mut HttpConnector<R>) {
    http.enforce_http(false);
    http.set_nodelay(endpoint.get_tcp_nodelay());
    http.set_keepalive(endpoint.get_tcp_keepalive());
    http.set_keepalive_interval(endpoint.get_tcp_keepalive_interval());
    http.set_keepalive_retries(endpoint.get_tcp_keepalive_retries());
    http.set_connect_timeout(endpoint.get_connect_timeout());
}

pub(crate) fn connect_tonic_endpoint(
    endpoint: Endpoint,
    uri: &Uri,
    dns_resolution: DNSResolution,
    tls_config: Option<&TlsClientConfig>,
) -> Channel {
    match (dns_resolution, tls_config) {
        (DNSResolution::Gai, None) => endpoint.connect_lazy(),
        (DNSResolution::Gai, Some(tls_config)) => {
            let mut http = HttpConnector::new();
            apply_http_options(&endpoint, &mut http);
            Channel::new(
                ReloadingTlsConnector::new(
                    http,
                    uri,
                    tls_config.clone(),
                    endpoint.get_connect_timeout(),
                ),
                endpoint,
            )
        }
        (DNSResolution::Headless, tls_config) => {
            // Headless DNS names need special consideration:
            // 1. We need to ensure all IPs are used across retries.
            // 2. The HTTP connector splits the connection timeout between all
            //    resolved addresses, so we don't want too many.
            let mut http = HttpConnector::new_with_resolver(RandomAddressResolver);
            apply_http_options(&endpoint, &mut http);

            if let Some(tls_config) = tls_config {
                Channel::new(
                    ReloadingTlsConnector::new(
                        http,
                        uri,
                        tls_config.clone(),
                        endpoint.get_connect_timeout(),
                    ),
                    endpoint,
                )
            } else {
                endpoint.connect_with_connector_lazy(http)
            }
        }
    }
}

pub fn create_tonic_channel<
    T: CommonClientConnectionOptions + Send + Sync + ?Sized,
    P: ListenerPort + GrpcPort,
>(
    address: AdvertisedAddress<P>,
    options: &T,
    dns_resolution: DNSResolution,
) -> Channel {
    let address = match address.into_address() {
        Ok(address) => address,
        Err(err) => {
            // Fail every call on this channel instead of panicking, for example when a peer from a
            // newer version advertises a scheme this version cannot dial.
            warn!("Cannot dial peer address: {err}");
            let reason: Arc<str> = err.to_string().into();
            return Endpoint::from_static("http://127.0.0.1").connect_with_connector_lazy(
                tower::service_fn(move |_: Uri| {
                    let reason = Arc::clone(&reason);
                    async move {
                        Err::<TokioIo<UnixStream>, _>(io::Error::new(
                            io::ErrorKind::Unsupported,
                            reason.to_string(),
                        ))
                    }
                }),
            );
        }
    };
    let endpoint = match &address {
        PeerNetAddress::Uds(_) => {
            // dummy endpoint required to specify an uds connector, it is not used anywhere
            Endpoint::try_from("http://127.0.0.1").expect("/ should be a valid Uri")
        }
        PeerNetAddress::Http(uri) => Channel::builder(uri.clone()),
    };

    let endpoint = apply_options(endpoint, options);

    // Fabric peers that advertise https:// require the fabric client TLS
    // identity regardless of which channel factory dials them (metadata-store,
    // raft, control channels all go through here).
    let tls_config = address.is_tls().then(TlsClientConfig::global).flatten();

    match address {
        PeerNetAddress::Uds(uds_path) => {
            endpoint.connect_with_connector_lazy(tower::service_fn(move |_: Uri| {
                let uds_path = uds_path.clone();
                async move {
                    Ok::<_, io::Error>(TokioIo::new(UnixStream::connect(uds_path).await?))
                }
            }))
        }
        PeerNetAddress::Http(uri) => {
            connect_tonic_endpoint(endpoint, &uri, dns_resolution, tls_config)
        }
    }
}

/// Applies the common client options, including HTTP/2 flow control, to a tonic endpoint.
pub(crate) fn apply_options<T: CommonClientConnectionOptions + Send + Sync + ?Sized>(
    endpoint: Endpoint,
    options: &T,
) -> Endpoint {
    let endpoint = if let Some(request_timeout) = options.request_timeout() {
        endpoint.timeout(request_timeout)
    } else {
        endpoint
    }
    .connect_timeout(options.connect_timeout())
    .http2_keep_alive_interval(options.keep_alive_interval())
    .keep_alive_timeout(options.keep_alive_timeout())
    // this true by default, but this is to guard against any change in defaults
    .tcp_nodelay(true);

    // tonic applies the window sizes before adaptive mode, and enabling adaptive mode resets both
    // windows to 64 KiB, so each mode sets only its own knobs.
    match options.http2_flow_control() {
        Http2FlowControl::Adaptive => endpoint.http2_adaptive_window(true),
        Http2FlowControl::Fixed {
            stream_window,
            connection_window,
        } => endpoint
            .http2_adaptive_window(false)
            .initial_stream_window_size(stream_window)
            .initial_connection_window_size(connection_window),
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("failed handling hyper connection: {0}")]
    HandlingConnection(#[from] GenericError),
    #[error(transparent)]
    Shutdown(#[from] ShutdownError),
    #[error("configuration error: {0}")]
    Configuration(String),
}

#[instrument(
    level = "error",
    name = "server",
    skip_all,
    fields(server_name = %P::NAME, uds.path = tracing::field::Empty, server.address = tracing::field::Empty, server.port = tracing::field::Empty)
)]
pub async fn run_hyper_server<P: ListenerPort, S, B>(
    listeners: Listeners<P>,
    service: S,
    on_stop: impl Fn(),
    tls: Option<ListenerTls>,
) -> Result<(), Error>
where
    S: hyper::service::Service<http::Request<Incoming>, Response = hyper::Response<B>>
        + Send
        + Clone
        + 'static,
    S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    S::Future: Send,
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    if let Some(uds_path) = listeners.uds_address() {
        Span::current().record("uds.path", uds_path.display().to_string());
    }

    if let Some(socket_addr) = listeners.tcp_address() {
        Span::current().record("server.address", socket_addr.ip().to_string());
        Span::current().record("server.port", socket_addr.port());
    }

    if tls.is_some() {
        info!("Server listening with TLS enabled");
    } else {
        info!("Server listening");
    }
    run_listener_loop(listeners, service, P::NAME, tls).await?;
    on_stop();

    info!("Stopped listening");

    Ok(())
}

async fn run_listener_loop<P: ListenerPort, S, B>(
    mut listeners: Listeners<P>,
    service: S,
    server_name: &'static str,
    tls: Option<ListenerTls>,
) -> Result<(), Error>
where
    S: hyper::service::Service<http::Request<Incoming>, Response = hyper::Response<B>>
        + Send
        + Clone
        + 'static,
    S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    S::Future: Send,
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let mut configuration = Configuration::live();
    let listener_shutdown = cancellation_token();
    let graceful_shutdown = GracefulShutdown::new();
    let task_name: Arc<str> = Arc::from(format!("{server_name}-socket"));

    loop {
        tokio::select! {
            biased;
            _ = listener_shutdown.cancelled() => {
                debug!("Shutdown requested, will stop listening to new connections");
                drop(listeners);
                break;
            }
            (stream, peer_addr) = listeners.accept() => {
                let socket_span = error_span!("SocketHandler", ?peer_addr);

                let config = configuration.live_load();
                let network_options = &config.networking;
                let mut builder = hyper_util::server::conn::auto::Builder::new(TaskCenterExecutor);
                builder
                    .http2()
                    .timer(hyper_util::rt::TokioTimer::default())
                    // Fixed windows, as on the client end (`GrpcConnector`).
                    .adaptive_window(false)
                    .initial_connection_window_size(network_options.connection_window_size())
                    .initial_stream_window_size(network_options.stream_window_size())
                    .keep_alive_interval(Some(network_options.http2_keep_alive_interval.into()))
                    .keep_alive_timeout(network_options.http2_keep_alive_timeout.into());

                match stream {
                    Either::Left(tcp_stream) => {
                        let tls = tls.clone();
                        let service = service.clone();
                        let graceful_shutdown = graceful_shutdown.watcher();
                        let listener_shutdown = listener_shutdown.clone();

                        TaskCenter::spawn(TaskKind::SocketHandler, task_name.clone(), async move {
                            let stream = match negotiate_tcp_transport(
                                tcp_stream,
                                tls.as_ref(),
                                async move {
                                    tokio::select! {
                                        () = listener_shutdown.cancelled() => {}
                                        () = cancellation_watcher() => {}
                                    }
                                },
                            )
                            .await
                            {
                                Ok(Some(stream)) => stream,
                                // Cancelled mid-negotiation; nothing to serve.
                                Ok(None) => return Ok(()),
                                Err(e) => {
                                    debug!("TCP transport negotiation failed: {e}");
                                    return Ok(());
                                }
                            };
                            trace!("New tcp connection accepted");
                            let connection = graceful_shutdown.watch(
                                builder
                                    .serve_connection(TokioIo::new(stream), service)
                                    .into_owned(),
                            );
                            serve_connection(connection).await
                        }.instrument(socket_span))?;
                    },
                    Either::Right(unix_stream) => {
                        let io = TokioIo::new(unix_stream);
                        let connection = graceful_shutdown.watch(builder
                            .serve_connection(io, service.clone()).into_owned());
                        TaskCenter::spawn(TaskKind::SocketHandler, task_name.clone(), async move {
                            trace!("New uds connection accepted");
                            serve_connection(connection).await
                        }.instrument(socket_span))?;
                    }
                }
            }
        }
    }

    debug!("Draining current connections");
    tokio::select! {
        () = graceful_shutdown.shutdown() => {
            debug!("All connections completed gracefully");

        },
        () = tokio::time::sleep(Duration::from_secs(30)) => {
            info!("Some connections are taking longer to drain, dropping them");
        }
    }

    Ok(())
}

/// TLS materials and enforcement mode of one HTTP listener, as handed to
/// [`run_hyper_server`]. Cloning is cheap: the certificate is behind an
/// `ArcSwap` that the reloader updates in place.
#[derive(Clone)]
pub struct ListenerTls {
    tls: TlsServerConfig,
    mode: TlsMode,
    listener: &'static str,
}

impl ListenerTls {
    pub fn new(tls: TlsServerConfig, mode: TlsMode, listener: &'static str) -> Self {
        Self {
            tls,
            mode,
            listener,
        }
    }

    pub fn tls(&self) -> &TlsServerConfig {
        &self.tls
    }

    pub fn mode(&self) -> TlsMode {
        self.mode
    }

    pub fn listener(&self) -> &'static str {
        self.listener
    }
}

/// Upper bound on the TLS protocol sniff + handshake for a newly accepted
/// TCP connection. This runs in the per-connection task, so it bounds resource
/// usage per connection rather than protecting the accept loop. The budget
/// covers the plaintext sniff and the handshake together.
pub const TLS_NEGOTIATION_TIMEOUT: Duration = Duration::from_secs(15);

/// Establishes the application-layer transport on a freshly accepted TCP
/// stream.
///
/// - `None` or [`TlsMode::Off`]: the stream is passed through untouched (no
///   sniff, no metrics).
/// - [`TlsMode::Require`]: a TLS handshake is mandatory.
/// - [`TlsMode::Allow`] / [`TlsMode::Prefer`]: one byte is sniffed (0x16 is a
///   TLS ClientHello) to decide between TLS and plaintext, both inside the same
///   [`TLS_NEGOTIATION_TIMEOUT`] budget as the handshake.
///
/// Returns `Ok(None)` when `cancel` fires or the peer closed before sending
/// anything, so the caller can drop the connection without noise.
pub async fn negotiate_tcp_transport(
    tcp_stream: tokio::net::TcpStream,
    tls: Option<&ListenerTls>,
    cancel: impl Future<Output = ()>,
) -> Result<
    Option<Either<tokio_rustls::server::TlsStream<tokio::net::TcpStream>, tokio::net::TcpStream>>,
    Error,
> {
    let Some(tls) = tls else {
        return Ok(Some(Either::Right(tcp_stream)));
    };
    if !tls.mode.is_enabled() {
        return Ok(Some(Either::Right(tcp_stream)));
    }

    let listener = tls.listener;
    let mode = tls.mode;

    let negotiate = async move {
        match mode {
            TlsMode::Require => Ok(Some(Either::Left(
                tls_handshake(tls.tls.tls_acceptor(), tcp_stream, listener).await?,
            ))),
            TlsMode::Allow | TlsMode::Prefer => {
                // A poor man's TLS sniffer: it distinguishes TLS (ClientHello
                // starts with 0x16) from HTTP plaintext (no HTTP method starts
                // with 0x16). Any other plaintext protocol would need a real
                // sniffer.
                let mut peek_buf = [0u8; 1];
                match tcp_stream.peek(&mut peek_buf).await {
                    // The peer closed before sending anything.
                    Ok(0) => Ok(None),
                    Ok(_) if peek_buf[0] == 0x16 => {
                        // Resolve the acceptor only once TLS is known to be in
                        // use: plaintext connections never touch the ArcSwap,
                        // and a peer that opens the connection idle and then
                        // sends a ClientHello after a rotation still gets the
                        // fresh certificate.
                        let acceptor = tls.tls.tls_acceptor();
                        Ok(Some(Either::Left(
                            tls_handshake(acceptor, tcp_stream, listener).await?,
                        )))
                    }
                    Ok(_) => {
                        counter!(TLS_CONNECTIONS_TOTAL, "listener" => listener, "transport" => "plaintext")
                            .increment(1);
                        Ok(Some(Either::Right(tcp_stream)))
                    }
                    Err(e) => Err(Error::Io(e)),
                }
            }
            // Handled above; kept for exhaustiveness.
            TlsMode::Off => Ok(Some(Either::Right(tcp_stream))),
        }
    };

    tokio::select! {
        biased;
        () = cancel => Ok(None),
        result = tokio::time::timeout(TLS_NEGOTIATION_TIMEOUT, negotiate) => match result {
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
}

async fn tls_handshake(
    acceptor: tokio_rustls::TlsAcceptor,
    tcp_stream: tokio::net::TcpStream,
    listener: &'static str,
) -> Result<tokio_rustls::server::TlsStream<tokio::net::TcpStream>, Error> {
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
/// resumption negotiates no group at all; a resumed handshake is still a
/// successful handshake, so it is reported as `"none"` instead of panicking.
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
        "kx_group" => kx_group
    )
    .increment(1);
}

async fn serve_connection(
    connection: impl Future<Output = Result<(), Box<dyn std::error::Error + Send + Sync>>>,
) -> Result<(), anyhow::Error> {
    if let Err(e) = connection.await {
        if let Some(hyper_error) = e.downcast_ref::<hyper::Error>() {
            if hyper_error.is_incomplete_message() {
                debug!("Connection closed before request completed");
            } else {
                debug!("Connection error: {hyper_error}")
            }
        } else {
            debug!("Connection terminated due to error: {e}");
        }
    } else {
        trace!("Connection completed cleanly");
    }
    Ok(())
}

#[derive(Clone, Default)]
struct TaskCenterExecutor;

impl<F> hyper::rt::Executor<F> for TaskCenterExecutor
where
    F: Future + 'static + Send,
    F::Output: Send + 'static,
{
    fn execute(&self, fut: F) {
        let _ = TaskCenter::spawn_child(TaskKind::H2ServerStream, "h2stream", async move {
            // ignore the future output
            let _ = fut.await;
            Ok(())
        });
    }
}

/// RandomAddressResolver is adapted from the default GaiResolver used in hyper_util:
/// https://github.com/hyperium/hyper-util/blob/v0.1.18/src/client/legacy/connect/dns.rs#L44
/// But instead of returning the full list of resolved ips in the order from getaddressinfo,
/// we choose a single random ipv4 and ipv6.
/// This allows us to handle headless initial addresses much better, as even if the dns server returns a random
/// address order, gai tends to reorder based on some proximity heuristics which mean we will never
/// hit all the IPs; resolving 100 times may have the same ip as the first returned every time.
#[derive(Clone)]
struct RandomAddressResolver;

pub struct RandomAddressResolverFuture<R>(JoinHandle<Result<R, io::Error>>);

impl tower::Service<hyper_util::client::legacy::connect::dns::Name> for RandomAddressResolver {
    type Response = std::iter::Chain<
        std::option::IntoIter<std::net::SocketAddr>,
        std::option::IntoIter<std::net::SocketAddr>,
    >;
    type Error = io::Error;
    type Future = RandomAddressResolverFuture<Self::Response>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, name: hyper_util::client::legacy::connect::dns::Name) -> Self::Future {
        RandomAddressResolverFuture(tokio::task::spawn_blocking(move || {
            use rand::seq::IteratorRandom;

            let addrs: Vec<_> =
                std::net::ToSocketAddrs::to_socket_addrs(&(name.as_str(), 0))?.collect();

            // the http connector cares about whether the first ip is ipv4 or ipv6 for the purposes of happy eyeballs
            // ie, if the first ip is v6, it will prefer v6
            let first_ipv4 = addrs.first().map(|addr| addr.is_ipv4()).unwrap_or(true);

            let ipv4s = addrs.iter().filter(|addr| addr.is_ipv4());
            let ipv6s = addrs.iter().filter(|addr| addr.is_ipv6());

            let rand = &mut rand::rng();
            let random_ipv4 = ipv4s.choose(rand).cloned();
            let random_ipv6 = ipv6s.choose(rand).cloned();

            if first_ipv4 {
                Ok(random_ipv4.into_iter().chain(random_ipv6))
            } else {
                Ok(random_ipv6.into_iter().chain(random_ipv4))
            }
        }))
    }
}

impl<R> Future for RandomAddressResolverFuture<R> {
    type Output = Result<R, io::Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map(|res| match res {
            Ok(Ok(addrs)) => Ok(addrs),
            Ok(Err(err)) => Err(err),
            Err(join_err) => Err(io::Error::new(io::ErrorKind::Interrupted, join_err)),
        })
    }
}

#[cfg(test)]
mod tests {
    use restate_types::net::address::AdvertisedHost;

    use super::*;

    /// `AdvertisedHost` copies the DNS name rule from rustls so that every host it accepts is a
    /// TLS server name. Check that agreement in both directions.
    #[test]
    fn advertised_hosts_are_tls_server_names() {
        let server_name =
            |host: &str| tls_server_name(&format!("https://{host}:5122").parse::<Uri>().unwrap());
        for host in [
            "node-7.example.com",
            "node_1",
            "host.",
            "10.1.7.3",
            "[2001:db8::7]",
        ] {
            host.parse::<AdvertisedHost>()
                .unwrap_or_else(|err| panic!("{host}: {err}"));
            server_name(host).unwrap_or_else(|err| panic!("{host}: {err}"));
        }
        // Valid URI hosts that are neither DNS names nor IP addresses.
        for host in ["[gggg::1]", "bad$name", "a-.b", "host.123", &"a".repeat(64)] {
            assert!(host.parse::<AdvertisedHost>().is_err(), "{host}");
            assert!(server_name(host).is_err(), "{host}");
        }
    }

    // ------------------------------------------------------------------
    // Transport negotiation tests. Each one runs on a real loopback socket.
    // ------------------------------------------------------------------

    use crate::network::tls::ServerTlsSpec;
    use rustls::pki_types::CertificateDer as PkiCertificateDer;
    use rustls::pki_types::pem::PemObject;
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};

    /// Self-signed localhost identity written to `dir`; the certificate is its
    /// own trust anchor, which keeps the client side simple.
    fn test_listener_tls(
        dir: &std::path::Path,
        mode: TlsMode,
        require_client_auth: bool,
        allowed_subject_names: Vec<String>,
    ) -> ListenerTls {
        let ca = test_ca(dir);
        listener_tls_with_ca(dir, &ca, mode, require_client_auth, allowed_subject_names)
    }

    fn listener_tls_with_ca(
        dir: &std::path::Path,
        ca: &rcgen::CertifiedIssuer<'static, rcgen::KeyPair>,
        mode: TlsMode,
        require_client_auth: bool,
        allowed_subject_names: Vec<String>,
    ) -> ListenerTls {
        let params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, ca).unwrap();
        let cert_path = dir.join("tls.crt");
        let key_path = dir.join("tls.key");
        std::fs::write(&cert_path, cert.pem()).unwrap();
        std::fs::write(&key_path, key.serialize_pem()).unwrap();
        let spec = ServerTlsSpec {
            listener: "test",
            cert_file: cert_path,
            key_file: key_path,
            ca_files: vec![dir.join("ca.pem")],
            require_client_auth,
            allowed_subject_names,
            refresh_interval: Duration::from_secs(60),
            alpn_protocols: vec![b"h2".to_vec()],
        };
        ListenerTls::new(TlsServerConfig::from_spec(&spec).unwrap(), mode, "test")
    }

    /// Writes a CA certificate to `dir/ca.pem` and returns its issuer.
    fn test_ca(dir: &std::path::Path) -> rcgen::CertifiedIssuer<'static, rcgen::KeyPair> {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = rcgen::CertifiedIssuer::self_signed(params, rcgen::KeyPair::generate().unwrap())
            .unwrap();
        std::fs::write(dir.join("ca.pem"), ca.pem()).unwrap();
        ca
    }

    fn test_roots(dir: &std::path::Path) -> rustls::RootCertStore {
        let pem = std::fs::read(dir.join("ca.pem")).unwrap();
        let mut roots = rustls::RootCertStore::empty();
        for cert in PkiCertificateDer::pem_slice_iter(&pem) {
            roots.add(cert.unwrap()).unwrap();
        }
        roots
    }

    fn test_client_config(dir: &std::path::Path) -> rustls::ClientConfig {
        rustls::ClientConfig::builder_with_provider(
            Arc::new(crate::network::tls::crypto_provider()),
        )
        .with_protocol_versions(crate::network::tls::PROTOCOL_VERSIONS)
        .unwrap()
        .with_root_certificates(test_roots(dir))
        .with_no_client_auth()
    }

    fn client_config_with_identity(
        dir: &std::path::Path,
        ca: &rcgen::CertifiedIssuer<'static, rcgen::KeyPair>,
        params: rcgen::CertificateParams,
        key: &rcgen::KeyPair,
    ) -> rustls::ClientConfig {
        let cert = params.signed_by(key, ca).unwrap();
        rustls::ClientConfig::builder_with_provider(
            Arc::new(crate::network::tls::crypto_provider()),
        )
        .with_protocol_versions(crate::network::tls::PROTOCOL_VERSIONS)
        .unwrap()
        .with_root_certificates(test_roots(dir))
        .with_client_auth_cert(
            vec![cert.der().clone()],
            rustls::pki_types::PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(
                key.serialize_der(),
            )),
        )
        .unwrap()
    }

    type Negotiated = Option<Either<tokio_rustls::server::TlsStream<TcpStream>, TcpStream>>;

    /// Starts a one-shot server that negotiates the transport of the first
    /// accepted connection, returning the task and the bound address.
    async fn negotiate_on(
        tls: Option<ListenerTls>,
    ) -> (
        tokio::task::JoinHandle<Result<Negotiated, Error>>,
        std::net::SocketAddr,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            negotiate_tcp_transport(stream, tls.as_ref(), std::future::pending()).await
        });
        (handle, addr)
    }

    async fn tls_connect(
        addr: std::net::SocketAddr,
        config: rustls::ClientConfig,
    ) -> Result<tokio_rustls::client::TlsStream<TcpStream>, io::Error> {
        let stream = TcpStream::connect(addr).await?;
        tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(
                rustls::pki_types::ServerName::try_from("localhost").unwrap(),
                stream,
            )
            .await
    }

    /// Catches: falling through to plaintext in `require` mode (both for a
    /// plaintext peer and for our own routing), and performing a handshake in
    /// `off` mode. Also checks that the policy's first key exchange group is the
    /// one actually negotiated.
    #[tokio::test]
    async fn require_accepts_tls_and_rejects_plaintext_while_off_passes_through() {
        let dir = restate_test_util::tempdir().unwrap();
        let tls = test_listener_tls(dir.path(), TlsMode::Require, false, vec![]);

        let (handle, addr) = negotiate_on(Some(tls.clone())).await;
        let tls_stream = tls_connect(addr, test_client_config(dir.path()))
            .await
            .expect("TLS client must be accepted in require mode");
        assert_eq!(
            tls_stream
                .get_ref()
                .1
                .negotiated_key_exchange_group()
                .map(|group| group.name()),
            Some(rustls::NamedGroup::X25519MLKEM768)
        );
        assert!(matches!(
            handle.await.unwrap().unwrap(),
            Some(Either::Left(_))
        ));

        // Plaintext must not be served.
        let (handle, addr) = negotiate_on(Some(tls)).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        assert!(handle.await.unwrap().is_err());

        // `off` passes the stream through untouched.
        let off = test_listener_tls(dir.path(), TlsMode::Off, false, vec![]);
        let (handle, addr) = negotiate_on(Some(off)).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        assert!(matches!(
            handle.await.unwrap().unwrap(),
            Some(Either::Right(_))
        ));
    }

    /// Catches: supporting only one transport in `allow`/`prefer` mode.
    #[tokio::test]
    async fn allow_serves_tls_and_plaintext_on_the_same_listener() {
        let dir = restate_test_util::tempdir().unwrap();
        let tls = test_listener_tls(dir.path(), TlsMode::Allow, false, vec![]);

        let (handle, addr) = negotiate_on(Some(tls.clone())).await;
        tls_connect(addr, test_client_config(dir.path()))
            .await
            .expect("TLS must be accepted in allow mode");
        assert!(matches!(
            handle.await.unwrap().unwrap(),
            Some(Either::Left(_))
        ));

        let (handle, addr) = negotiate_on(Some(tls)).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        assert!(matches!(
            handle.await.unwrap().unwrap(),
            Some(Either::Right(_))
        ));
    }

    /// Catches: reporting an early EOF as a handshake error (metric noise) or
    /// as a plaintext connection.
    #[tokio::test]
    async fn early_eof_returns_nothing_to_serve() {
        let dir = restate_test_util::tempdir().unwrap();
        let tls = test_listener_tls(dir.path(), TlsMode::Allow, false, vec![]);
        let (handle, addr) = negotiate_on(Some(tls)).await;
        drop(TcpStream::connect(addr).await.unwrap());
        assert!(handle.await.unwrap().unwrap().is_none());
    }

    /// Catches: cancellation not being observed during negotiation.
    #[tokio::test]
    async fn cancellation_mid_negotiation_returns_nothing_to_serve() {
        let dir = restate_test_util::tempdir().unwrap();
        let tls = test_listener_tls(dir.path(), TlsMode::Allow, false, vec![]);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            negotiate_tcp_transport(stream, Some(&tls), async move {
                let _ = rx.await;
            })
            .await
        });
        let _stream = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        tx.send(()).unwrap();
        assert!(handle.await.unwrap().unwrap().is_none());
    }

    /// Catches: missing timeouts, a per-phase budget instead of one shared
    /// budget, and unbounded waits on a peer that stalls before the first byte
    /// or after sending the 0x16 TLS prefix.
    #[tokio::test(start_paused = true)]
    async fn stalled_peers_time_out_within_one_budget() {
        let dir = restate_test_util::tempdir().unwrap();
        let tls = test_listener_tls(dir.path(), TlsMode::Allow, false, vec![]);

        // The peer stays silent for 10s, then sends the TLS ClientHello prefix
        // and stalls again. A per-phase budget (15s sniff + 15s handshake)
        // would survive the extra 5s; the single shared budget must not.
        let started = tokio::time::Instant::now();
        let (handle, addr) = negotiate_on(Some(tls.clone())).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }

        tokio::time::advance(Duration::from_secs(10)).await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(
            !handle.is_finished(),
            "negotiation must still be pending after 10s of silence"
        );

        stream.write_all(&[0x16]).await.unwrap();
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }

        // Just before the 15s deadline the handshake is still pending.
        tokio::time::advance(Duration::from_millis(4_999)).await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(
            !handle.is_finished(),
            "negotiation must still be pending at 14.999s"
        );

        // 2ms more crosses the 15s budget measured from accept; check readiness
        // before awaiting so paused-time auto-advance cannot mask a 25s budget.
        tokio::time::advance(Duration::from_millis(2)).await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(
            handle.is_finished(),
            "negotiation must have timed out at 15.001s, not waited for a second phase budget"
        );
        assert!(
            started.elapsed() < Duration::from_secs(16),
            "elapsed simulated time {:?} exceeded the single 15s budget",
            started.elapsed()
        );

        let err = handle.await.unwrap().unwrap_err();
        assert!(
            matches!(&err, Error::Io(e) if e.kind() == io::ErrorKind::TimedOut),
            "one shared 15s budget must cover peek and handshake: {err}"
        );
    }

    /// Catches: labelling `kx_group` with the internal `SupportedKxGroup`
    /// debug representation instead of the negotiated group name, and panicking
    /// on TLS 1.2 session resumption where no group is negotiated.
    #[test]
    fn kx_group_label_uses_the_negotiated_group_name() {
        assert_eq!(
            kx_group_label(Some(rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768)),
            "X25519MLKEM768"
        );
        assert_eq!(
            kx_group_label(Some(rustls::crypto::aws_lc_rs::kx_group::X25519)),
            "X25519"
        );
        assert_eq!(kx_group_label(None), "none");
    }

    /// Catches: dropping client-auth enforcement (missing cert accepted) and
    /// dropping the subject-name authorization step (foreign SAN accepted).
    #[tokio::test]
    async fn require_client_auth_enforces_certificate_and_subject() {
        let dir = restate_test_util::tempdir().unwrap();
        let ca = test_ca(dir.path());
        let tls = listener_tls_with_ca(
            dir.path(),
            &ca,
            TlsMode::Require,
            true,
            vec!["restate-node".to_owned()],
        );

        // No client certificate: the server rejects the connection. TLS 1.3
        // completes the client-visible handshake before the certificate is
        // verified, so the rejection is observed server-side.
        let (handle, addr) = negotiate_on(Some(tls.clone())).await;
        let _ = tls_connect(addr, test_client_config(dir.path())).await;
        assert!(handle.await.unwrap().is_err());

        // Certificate with a non-matching subject: rejected.
        let wrong_san = client_config_with_identity(
            dir.path(),
            &ca,
            rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap(),
            &rcgen::KeyPair::generate().unwrap(),
        );
        let (handle, addr) = negotiate_on(Some(tls.clone())).await;
        let _ = tls_connect(addr, wrong_san).await;
        assert!(handle.await.unwrap().is_err());

        // Matching subject ("restate-node" CN) is accepted.
        let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "restate-node");
        let key = rcgen::KeyPair::generate().unwrap();
        let right = client_config_with_identity(dir.path(), &ca, params, &key);
        let (handle, addr) = negotiate_on(Some(tls)).await;
        tls_connect(addr, right)
            .await
            .expect("matching SAN/CN must be accepted");
        assert!(matches!(
            handle.await.unwrap().unwrap(),
            Some(Either::Left(_))
        ));
    }

    /// Catches: spawning `SocketHandler` with an unlinked cancellation token
    /// that ignores the listener task's shutdown (e.g. `AdminApiServer` shuts
    /// down before `SocketHandler`), causing an idle TLS peer to hold the
    /// listener open until `TLS_NEGOTIATION_TIMEOUT` (15s).
    #[test]
    fn listener_shutdown_cancels_pending_tls_negotiation() {
        let dir = restate_test_util::tempdir().unwrap();
        let tls = test_listener_tls(dir.path(), TlsMode::Require, false, vec![]);

        let tc = crate::TaskCenterBuilder::default().build().unwrap();
        let tc_handle = tc.to_handle();
        tc.block_on(async move {
            let mut config = Configuration::new_random_ports();
            config.common.roles = enumset::EnumSet::only(restate_types::nodes_config::Role::Admin);
            let mut book = restate_types::net::listener::AddressBook::new(dir.path().to_path_buf());
            book.bind_from_config(&config).await.unwrap();
            let addr = book
                .get_bound_addresses::<restate_types::net::address::AdminPort>()
                .unwrap()
                .tcp_bind_address()
                .unwrap();
            let listeners = book.take_listeners::<restate_types::net::address::AdminPort>();

            let service = hyper::service::service_fn(|_req: http::Request<Incoming>| async {
                Ok::<_, std::convert::Infallible>(http::Response::new(String::new()))
            });
            let server_task = tc_handle
                .run_sync(|| {
                    TaskCenter::spawn(
                        TaskKind::AdminApiServer,
                        "admin-shutdown-test",
                        async move {
                            run_hyper_server(listeners, service, || {}, Some(tls))
                                .await
                                .map_err(anyhow::Error::from)
                        },
                    )
                })
                .unwrap();

            // Open a TCP connection and send nothing so the handler blocks in TLS negotiation.
            let _stalled = TcpStream::connect(addr).await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;

            // Cancel ONLY the AdminApiServer task (matching TaskCenter shutdown order,
            // where AdminApiServer drains before SocketHandler tasks are cancelled).
            let handle = tc_handle
                .cancel_task(server_task)
                .expect("server task is running");
            let result = tokio::time::timeout(Duration::from_secs(2), handle).await;
            assert!(
                result.is_ok(),
                "listener shutdown must cancel pending TLS negotiations immediately, not wait 15s"
            );
        })
        .unwrap();
        drop(tc);
    }
}

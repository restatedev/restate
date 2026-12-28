// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::convert::Infallible;
use std::future::Future;
use std::num::NonZeroU32;
use std::time::Duration;

use codederror::CodedError;
use http::{Request, Response};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use hyper_util::server::conn::auto;
use metrics::counter;
use restate_wal_protocol::v2::{Envelope, Raw};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::either::Either;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tower::{ServiceBuilder, ServiceExt};
use tower_http::classify::ServerErrorsFailureClass;
use tower_http::cors::CorsLayer;
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::normalize_path::NormalizePathLayer;
use tower_http::trace::TraceLayer;
use tracing::{Span, debug, info, info_span, instrument};

use restate_core::network::misdirected_requests::MisdirectedRequestsLayer;
use restate_core::network::net_util::{ListenerTls, negotiate_tcp_transport};
use restate_core::network::{TransportConnect, hyper_error_status};
use restate_core::{TaskCenter, TaskCenterFutureExt, cancellation_token, task_center};
use restate_ingestion_client::IngestionClient;
use restate_types::Versioned;
use restate_types::config::{Configuration, IngressOptions};
use restate_types::errors::GenericError;
use restate_types::health::HealthStatus;
use restate_types::live::{BoxLiveLoad, Live, LiveLoad};
use restate_types::net::address::{HttpIngressPort, ListenerPort, SocketAddress};
use restate_types::net::listener::Listeners;
use restate_types::protobuf::common::IngressStatus;
use restate_types::schema::deployment::DeploymentResolver;
use restate_types::schema::invocation_target::InvocationTargetResolver;
use restate_types::schema::service::ServiceMetadataResolver;
use restate_util_time::DurationExt;

use super::*;
use crate::handler::Handler;
use crate::ingestion::{Decision, is_grpc_request};
use crate::metric_definitions::{HTTP_CONNECTION_CREATED, HTTP_CONNECTION_DROPPED};

#[derive(Debug, thiserror::Error, CodedError)]
pub enum IngressServerError {
    #[error("error while running ingress http server: {0}")]
    #[code(unknown)]
    Running(#[from] hyper::Error),
}

pub struct HyperServerIngress<T, Schemas, Dispatcher> {
    listeners: Listeners<HttpIngressPort>,
    ingress_options: BoxLiveLoad<IngressOptions>,
    ingestion_client: IngestionClient<T, Envelope<Raw>>,
    // Parameters to build the layers
    schemas: Live<Schemas>,
    dispatcher: Dispatcher,
    tls: Option<ListenerTls>,

    health: HealthStatus<IngressStatus>,
}

impl<T, Schemas, Dispatcher> HyperServerIngress<T, Schemas, Dispatcher>
where
    T: TransportConnect,
    Schemas: ServiceMetadataResolver
        + InvocationTargetResolver
        + DeploymentResolver
        + Versioned
        + Clone
        + Send
        + Sync
        + 'static,
    Dispatcher: RequestDispatcher + Clone + Send + Sync + 'static,
{
    pub fn from_options(
        ingress_options: BoxLiveLoad<IngressOptions>,
        ingestion_client: IngestionClient<T, Envelope<Raw>>,
        listeners: Listeners<HttpIngressPort>,
        dispatcher: Dispatcher,
        schemas: Live<Schemas>,
        health: HealthStatus<IngressStatus>,
    ) -> Self {
        crate::metric_definitions::describe_metrics();
        HyperServerIngress::new(
            listeners,
            ingestion_client,
            ingress_options,
            schemas,
            dispatcher,
            health,
        )
    }
}

impl<T, Schemas, Dispatcher> HyperServerIngress<T, Schemas, Dispatcher>
where
    T: TransportConnect,
    Schemas: ServiceMetadataResolver
        + InvocationTargetResolver
        + DeploymentResolver
        + Versioned
        + Clone
        + Send
        + Sync
        + 'static,
    Dispatcher: RequestDispatcher + Clone + Send + Sync + 'static,
{
    pub(crate) fn new(
        listeners: Listeners<HttpIngressPort>,
        ingestion_client: IngestionClient<T, Envelope<Raw>>,
        ingress_options: BoxLiveLoad<IngressOptions>,
        schemas: Live<Schemas>,
        dispatcher: Dispatcher,
        health: HealthStatus<IngressStatus>,
    ) -> Self {
        health.update(IngressStatus::StartingUp);

        Self {
            listeners,
            ingestion_client,
            ingress_options,
            schemas,
            dispatcher,
            tls: None,
            health,
        }
    }

    pub fn with_tls(self, tls: Option<ListenerTls>) -> Self {
        Self { tls, ..self }
    }

    #[instrument(
        level = "error",
        name = "server",
        skip_all,
        fields(server_name = %HttpIngressPort::NAME, uds.path = tracing::field::Empty, server.address = tracing::field::Empty, server.port = tracing::field::Empty)
    )]
    pub async fn run(self) -> anyhow::Result<()> {
        let HyperServerIngress {
            mut listeners,
            ingestion_client,
            mut ingress_options,
            schemas,
            dispatcher,
            tls,
            health,
        } = self;

        // The tower stack below is built once, so these are snapshotted at startup and only
        // picked up again on restart. Per-connection settings are live-loaded in the accept loop.
        let (
            concurrency_limit,
            request_size_limit,
            ingestion_api_options,
            detailed_request_metrics,
        ) = {
            let options = ingress_options.live_load();
            (
                options.concurrent_api_requests_limit(),
                options.request_size_limit().get(),
                options.ingestion_api.clone(),
                options.detailed_request_metrics,
            )
        };

        let misdirected_requests = {
            let config = Configuration::pinned();
            config
                .common
                .reject_misdirected_requests
                .then(|| MisdirectedRequestsLayer::new(config.common.cluster_name()))
        };

        // BodyLimit only applies to the REST handlers. The grpc (ingestion API)
        // doesn't have a request size limit since it's a continues stream.
        let ingress_service = ServiceBuilder::new()
            .layer(RequestBodyLimitLayer::new(request_size_limit))
            .service(Handler::new(
                schemas.clone(),
                dispatcher,
                detailed_request_metrics,
            ));

        let grpc_service = ServiceBuilder::new()
            .layer(layers::load_shed::LoadShedLayer::new(
                ingestion_api_options.max_concurrent_streams(),
            ))
            .service(ingestion::ingestion_server(
                ingestion_client,
                schemas,
                ingestion_api_options.max_window_size(),
                request_size_limit,
            ));

        // Route the gRPC ingestion path to its own service; everything else keeps
        // flowing through the layered handler above.
        let service = ingestion::SteerRouter::new(
            ingress_service,
            grpc_service,
            move |req: &Request<Incoming>| {
                if is_grpc_request(req) && !ingestion_api_options.disable {
                    Decision::Right
                } else {
                    Decision::Left
                }
            },
        );

        // Prepare the handler
        let service = ServiceBuilder::new()
            .layer(
                TraceLayer::new_for_http()
                    .make_span_with(|request: &Request<_>| {
                        info_span!(
                            target: "restate_ingress_http::api",
                            "ingress-http-request",
                            http.version = ?request.version(),
                            http.request.method = %request.method(),
                            url.path = request.uri().path(),
                            url.query = request.uri().query().unwrap_or_default(),
                            url.scheme = request.uri().scheme_str().unwrap_or("http")
                        )
                    })
                    // Just log on response
                    .on_request(())
                    .on_eos(())
                    .on_body_chunk(())
                    .on_response(
                        move |response: &Response<_>, latency: Duration, span: &Span| {
                            debug!(
                                name: "access-log",
                                target: "restate_ingress_http::api",
                                parent: span,
                                { http.response.status_code = response.status().as_u16(), http.response.latency = %latency.friendly().to_seconds_span() },
                                "Replied"
                            )
                        },
                    )
                    .on_failure(
                        move |error: ServerErrorsFailureClass, latency: Duration, span: &Span| {
                            match error {
                                ServerErrorsFailureClass::StatusCode(_) => {
                                    // No need to log it, on_response will log it already
                                }
                                ServerErrorsFailureClass::Error(error_string) => {
                                    debug!(
                                        name: "access-log",
                                        target: "restate_ingress_http::api",
                                        parent: span,
                                        { error.type = error_string, http.response.latency = %latency.friendly().to_seconds_span() },
                                        "Failed processing"
                                    )
                                }
                            }
                        },
                    ),
            )
            .layer(NormalizePathLayer::trim_trailing_slash())
            .layer(CorsLayer::very_permissive())
            // Inside CORS so a browser caller can read the 421.
            .option_layer(misdirected_requests)
            .layer(layers::load_shed::LoadShedLayer::new(concurrency_limit))
            .layer(layers::tracing_context_extractor::HttpTraceContextExtractorLayer)
            .service(service);

        // todo(azmy): `CorsLayer` should sit above `RequestBodyLimitLayer` so CORS is applied
        // as early as possible. This is currently blocked because `CorsLayer` requires the
        // response body to implement `Default`, which `RequestBodyLimitLayer`'s body does not.
        // Tracked upstream in https://github.com/tower-rs/tower-http/pull/679  once merged,
        // move `CorsLayer` above `RequestBodyLimitLayer`.

        let shutdown = cancellation_token();

        if let Some(uds_path) = listeners.uds_address() {
            Span::current().record("uds.path", uds_path.display().to_string());
        }
        if let Some(socket_addr) = listeners.tcp_address() {
            Span::current().record("server.address", socket_addr.ip().to_string());
            Span::current().record("server.port", socket_addr.port());
        }
        if let Some(tls) = &tls {
            info!(
                mode = ?tls.mode(),
                "Ingress HTTP listening with TLS enabled"
            );
        } else {
            info!("Ingress HTTP listening");
        }
        health.update(IngressStatus::Ready);

        let mut inflight = TaskTracker::default();
        let force_shutdown = CancellationToken::new();

        // UDS
        loop {
            tokio::select! {
                (stream, peer_addr) = listeners.accept() => {
                    // Loaded per connection so that config updates apply to new connections
                    // without a restart. `handle_connection` doesn't await, so this borrow
                    // never crosses a yield point.
                    let options = ingress_options.live_load();
                    match stream {
                        Either::Left(tcp_stream) => {
                            Self::handle_tcp_connection(
                                tcp_stream,
                                peer_addr,
                                service.clone(),
                                options,
                                shutdown.child_token(),
                                force_shutdown.child_token(),
                                tls.clone(),
                                &mut inflight,
                            )?;
                        }
                        Either::Right(unix_stream) => {
                            Self::handle_connection(
                                unix_stream,
                                peer_addr,
                                service.clone(),
                                options,
                                shutdown.child_token(),
                                force_shutdown.child_token(),
                                &mut inflight,
                            )?;
                        }

                    }
                }
                  _ = shutdown.cancelled() => {
                      info!("HTTP ingress shutdown requested");
                      drop(listeners);
                      inflight.close();
                      break;
                }
            }
        }

        // drain in-flight requests (give them some time to finish)
        match tokio::time::timeout(Duration::from_secs(5), inflight.wait()).await {
            Ok(()) => {
                info!("All in-flight HTTP ingress connections drained");
            }
            Err(_) => {
                info!(
                    in_flight_tasks = inflight.len(),
                    "HTTP Ingress drain timeout elapsed; cancelling in-flight work",
                );
                // The force token wraps every tracked future, so this drops remaining
                // connection/request work instead of just stopping the wait.
                force_shutdown.cancel();
                inflight.wait().await;
            }
        }
        return Ok(());
    }

    fn handle_connection<S, H, F, B>(
        stream: S,
        remote_peer: SocketAddress,
        handler: H,
        ingress_options: &IngressOptions,
        drain: CancellationToken,
        force_shutdown: CancellationToken,
        inflight: &mut TaskTracker,
    ) -> anyhow::Result<()>
    where
        S: AsyncWrite + AsyncRead + Unpin + Send + 'static,
        F: Send + 'static,
        B: http_body::Body + Send + 'static,
        <B as http_body::Body>::Data: Send + 'static,
        <B as http_body::Body>::Error: Into<GenericError>,
        H: tower::Service<
                Request<Incoming>,
                Response = Response<B>,
                Error = Infallible,
                Future = F,
            > + Clone
            + Send
            + 'static,
    {
        // Copied out before the spawn so the connection task only captures scalars instead of
        // cloning the whole options struct per connection.
        let http2_max_concurrent_streams = ingress_options.http2_max_concurrent_streams();
        let keep_alive_interval = ingress_options.http2_keep_alive_interval();
        let keep_alive_timeout = ingress_options.http2_keep_alive_timeout();
        let tracker = inflight.clone();

        inflight.spawn(
            Self::serve_connection(
                stream,
                remote_peer,
                handler,
                http2_max_concurrent_streams,
                keep_alive_interval,
                keep_alive_timeout,
                drain,
                force_shutdown,
                tracker,
            )
            .in_current_tc(),
        );

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_tcp_connection<H, F, B>(
        tcp_stream: tokio::net::TcpStream,
        remote_peer: SocketAddress,
        handler: H,
        ingress_options: &IngressOptions,
        drain: CancellationToken,
        force_shutdown: CancellationToken,
        tls: Option<ListenerTls>,
        inflight: &mut TaskTracker,
    ) -> anyhow::Result<()>
    where
        F: Send + 'static,
        B: http_body::Body + Send + 'static,
        <B as http_body::Body>::Data: Send + 'static,
        <B as http_body::Body>::Error: Into<GenericError>,
        H: tower::Service<
                Request<Incoming>,
                Response = Response<B>,
                Error = Infallible,
                Future = F,
            > + Clone
            + Send
            + 'static,
    {
        let http2_max_concurrent_streams = ingress_options.http2_max_concurrent_streams();
        let keep_alive_interval = ingress_options.http2_keep_alive_interval();
        let keep_alive_timeout = ingress_options.http2_keep_alive_timeout();
        let tracker = inflight.clone();

        inflight.spawn(
            async move {
                let cancel = async {
                    tokio::select! {
                        _ = drain.cancelled() => {}
                        _ = force_shutdown.cancelled() => {}
                    }
                };
                let stream = match negotiate_tcp_transport(tcp_stream, tls.as_ref(), cancel).await {
                    Ok(Some(stream)) => stream,
                    // Cancelled mid-negotiation or peer went away; nothing to serve.
                    Ok(None) => return,
                    Err(err) => {
                        debug!("TCP transport negotiation failed: {err}");
                        return;
                    }
                };
                // Draining may have started while sniffing/handshaking.
                if drain.is_cancelled() || force_shutdown.is_cancelled() {
                    return;
                }
                Self::serve_connection(
                    stream,
                    remote_peer,
                    handler,
                    http2_max_concurrent_streams,
                    keep_alive_interval,
                    keep_alive_timeout,
                    drain,
                    force_shutdown,
                    tracker,
                )
                .await
            }
            .in_current_tc(),
        );

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn serve_connection<S, H, F, B>(
        stream: S,
        remote_peer: SocketAddress,
        handler: H,
        http2_max_concurrent_streams: Option<NonZeroU32>,
        keep_alive_interval: Option<Duration>,
        keep_alive_timeout: Duration,
        drain: CancellationToken,
        force_shutdown: CancellationToken,
        inflight: TaskTracker,
    ) where
        S: AsyncWrite + AsyncRead + Unpin + Send + 'static,
        F: Send + 'static,
        B: http_body::Body + Send + 'static,
        <B as http_body::Body>::Data: Send + 'static,
        <B as http_body::Body>::Error: Into<GenericError>,
        H: tower::Service<
                Request<Incoming>,
                Response = Response<B>,
                Error = Infallible,
                Future = F,
            > + Clone
            + Send
            + 'static,
    {
        let connect_info = ConnectInfo::new(remote_peer);
        counter!(HTTP_CONNECTION_CREATED).increment(1);

        let io = TokioIo::new(stream);
        let handler = hyper_util::service::TowerToHyperService::new(handler.map_request(
            move |mut req: Request<Incoming>| {
                req.extensions_mut().insert(connect_info.clone());
                req
            },
        ));

        let tc_executor = TaskCenterExecutor::new(
            TaskCenter::current(),
            inflight.clone(),
            force_shutdown.clone(),
        );

        let mut auto_connection = auto::Builder::new(tc_executor);
        auto_connection
            .http2()
            // hyper panics on keep-alive without a timer
            .timer(hyper_util::rt::TokioTimer::default())
            .adaptive_window(true)
            .keep_alive_interval(keep_alive_interval)
            .keep_alive_timeout(keep_alive_timeout);

        if let Some(max_concurrent_streams) = http2_max_concurrent_streams {
            auto_connection
                .http2()
                .max_concurrent_streams(max_concurrent_streams.get());
        }
        let mut serve_connection_fut =
            std::pin::pin!(auto_connection.serve_connection(io, handler));

        let mut draining = false;
        loop {
            tokio::select! {
                res = &mut serve_connection_fut => {
                    match res {
                        Ok(()) => {
                            counter!(HTTP_CONNECTION_DROPPED, "status" => "success").increment(1);
                            break;
                        },
                        Err(err) => {
                            if let Some(hyper_error) = err.downcast_ref::<hyper::Error>() {
                                let status = hyper_error_status(hyper_error);
                                counter!(HTTP_CONNECTION_DROPPED, "status" => status).increment(1);
                                debug!("Connection dropped: status={status}, err={hyper_error:?}");
                            } else {
                                counter!(HTTP_CONNECTION_DROPPED, "status" => "server-error").increment(1);
                                debug!("Error when serving the connection: {:?}", err);
                            }
                            break;
                        }
                    }
                }
                _ = drain.cancelled(), if !draining => {
                    // Ask clients to not send any more requests on this connection
                    serve_connection_fut.as_mut().graceful_shutdown();
                    draining = true;
                }
                _ = force_shutdown.cancelled() => {
                    counter!(HTTP_CONNECTION_DROPPED, "status" => "force-shutdown").increment(1);
                    break;
                }
            }
        }
    }
}

#[derive(Clone)]
struct TaskCenterExecutor {
    tc: task_center::Handle,
    inflight: TaskTracker,
    force_shutdown: CancellationToken,
}

impl TaskCenterExecutor {
    fn new(
        tc: task_center::Handle,
        inflight: TaskTracker,
        force_shutdown: CancellationToken,
    ) -> Self {
        Self {
            tc,
            inflight,
            force_shutdown,
        }
    }
}

impl<Fut> hyper::rt::Executor<Fut> for TaskCenterExecutor
where
    Fut: Future + Send + 'static,
    Fut::Output: Send + 'static,
{
    fn execute(&self, fut: Fut) {
        let tc = self.tc.clone();
        let force_shutdown = self.force_shutdown.clone();
        self.inflight.spawn(async move {
            tokio::select! {
                _ = force_shutdown.cancelled() => {}
                _ = fut.in_tc(&tc) => {}
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::mocks::*;
    use super::*;

    use http_body_util::BodyExt;
    use http_body_util::Full;
    use hyper_util::client::legacy::Client;
    use hyper_util::rt::TokioExecutor;
    use restate_core::TestCoreEnv;
    use restate_core::partitions::PartitionRouting;
    use restate_core::{TaskCenter, TaskKind};
    use restate_hyper_uds::UnixSocketConnector;
    use restate_ingestion_client::SessionOptions;
    use restate_test_util::assert_eq;
    use restate_types::config::IngressOptionsBuilder;
    use restate_types::health::Health;
    use restate_types::identifiers::WithInvocationId;
    use restate_types::invocation::InvocationTarget;
    use restate_types::invocation::client::InvocationOutputResponse;
    use restate_types::live::LiveLoadExt;
    use restate_types::partitions::state::PartitionReplicaSetStates;
    use restate_util_time::{FriendlyDuration, NonZeroFriendlyDuration};
    use serde::{Deserialize, Serialize};
    use std::future::ready;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpStream, UnixStream};
    use tracing_test::traced_test;

    use restate_core::network::tls::{ServerTlsSpec, TlsServerConfig};
    use restate_types::config::{Configuration, TlsMode};
    use restate_types::net::listener::AddressBook as TestAddressBook;
    use rustls::pki_types::ServerName;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct GreetingRequest {
        pub person: String,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct GreetingResponse {
        pub greeting: String,
    }

    #[restate_core::test]
    #[traced_test]
    async fn http_post() {
        let mut mock_dispatcher = MockRequestDispatcher::default();
        mock_dispatcher
            .expect_call()
            .once()
            .return_once(|invocation_request| {
                assert_eq!(
                    invocation_request.header.target.service_name(),
                    "greeter.Greeter"
                );
                assert_eq!(invocation_request.header.target.handler_name(), "greet");

                let greeting_req: GreetingRequest =
                    serde_json::from_slice(&invocation_request.body).unwrap();
                assert_eq!(&greeting_req.person, "Francesco");

                Box::pin(ready(Ok(InvocationOutput {
                    request_id: Default::default(),
                    invocation_id: Some(invocation_request.invocation_id()),
                    completion_expiry_time: None,
                    response: InvocationOutputResponse::Success(
                        InvocationTarget::service("greeter.Greeter", "greet"),
                        serde_json::to_vec(&GreetingResponse {
                            greeting: "Igal".to_string(),
                        })
                        .unwrap()
                        .into(),
                    ),
                })))
            });

        let socket_dir = restate_test_util::tempdir().unwrap();
        let socket_path = socket_dir.path().join("ingress.sock");
        bootstrap_test(
            Listeners::new_unix_listener(socket_path.clone()).unwrap(),
            mock_dispatcher,
            IngressOptions::default(),
        )
        .await;

        // Send the request
        let client = Client::builder(TokioExecutor::new())
            .http2_only(true)
            .build::<_, Full<Bytes>>(UnixSocketConnector::new(socket_path));

        let http_response = client
            .request(
                http::Request::post("http://localhost/greeter.Greeter/greet")
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .body(Full::new(
                        serde_json::to_vec(&GreetingRequest {
                            person: "Francesco".to_string(),
                        })
                        .unwrap()
                        .into(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();

        // Read the http_response_future
        assert_eq!(http_response.status(), http::StatusCode::OK);
        let (_, response_body) = http_response.into_parts();
        let response_bytes = response_body.collect().await.unwrap().to_bytes();
        let response_value: GreetingResponse = serde_json::from_slice(&response_bytes).unwrap();
        restate_test_util::assert_eq!(response_value.greeting, "Igal");
    }

    const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    const FRAME_SETTINGS: u8 = 0x4;
    const FRAME_PING: u8 = 0x6;
    const FLAG_ACK: u8 = 0x1;

    /// Reads a single HTTP/2 frame, returning `(type, flags)`, or `None` on EOF.
    async fn read_frame(stream: &mut UnixStream) -> Option<(u8, u8)> {
        let mut header = [0u8; 9];
        stream.read_exact(&mut header).await.ok()?;
        let len = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
        let mut payload = vec![0u8; len];
        stream.read_exact(&mut payload).await.ok()?;
        Some((header[3], header[4]))
    }

    /// Drives a raw HTTP/2 connection that deliberately never acknowledges keep-alive pings, and
    /// asserts the server both sends a ping and then hangs up on us. This covers the wire
    /// behavior of the keep-alive settings, including the timer the builder needs for them to
    /// have any effect at all.
    #[restate_core::test(start_paused = false)]
    async fn http2_keep_alive_closes_unresponsive_connection() {
        let socket_dir = restate_test_util::tempdir().unwrap();
        let socket_path = socket_dir.path().join("ingress.sock");

        bootstrap_test(
            Listeners::new_unix_listener(socket_path.clone()).unwrap(),
            MockRequestDispatcher::default(),
            IngressOptionsBuilder::default()
                .http2_keep_alive_interval(FriendlyDuration::from_millis(200))
                .http2_keep_alive_timeout(NonZeroFriendlyDuration::from_millis_unchecked(200))
                .build()
                .unwrap(),
        )
        .await;

        let mut stream = UnixStream::connect(&socket_path).await.unwrap();
        // Client preface, followed by an empty SETTINGS frame.
        stream.write_all(H2_PREFACE).await.unwrap();
        stream
            .write_all(&[0, 0, 0, FRAME_SETTINGS, 0, 0, 0, 0, 0])
            .await
            .unwrap();

        let outcome = tokio::time::timeout(Duration::from_secs(10), async {
            let mut pinged = false;
            loop {
                let Some((frame_type, flags)) = read_frame(&mut stream).await else {
                    // Server hung up.
                    return pinged;
                };
                match frame_type {
                    // Ack the server's settings so the connection is fully established, but
                    // never ack its pings.
                    FRAME_SETTINGS if flags & FLAG_ACK == 0 => stream
                        .write_all(&[0, 0, 0, FRAME_SETTINGS, FLAG_ACK, 0, 0, 0, 0])
                        .await
                        .unwrap(),
                    FRAME_PING if flags & FLAG_ACK == 0 => pinged = true,
                    _ => {}
                }
            }
        })
        .await;

        match outcome {
            Ok(true) => {}
            Ok(false) => panic!("connection was closed without the server ever sending a PING"),
            Err(_) => panic!("server kept an unresponsive connection open"),
        }
    }

    fn test_listener_tls(
        dir: &std::path::Path,
        mode: TlsMode,
    ) -> (ListenerTls, rcgen::Certificate) {
        let key = rcgen::KeyPair::generate().unwrap();
        let params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        let cert = params.self_signed(&key).unwrap();
        let cert_path = dir.join("ingress.crt");
        let key_path = dir.join("ingress.key");
        std::fs::write(&cert_path, cert.pem()).unwrap();
        std::fs::write(&key_path, key.serialize_pem()).unwrap();
        let spec = ServerTlsSpec {
            listener: "ingress",
            cert_file: cert_path,
            key_file: key_path,
            ca_files: Vec::new(),
            require_client_auth: false,
            allowed_subject_names: Vec::new(),
            refresh_interval: Duration::from_secs(60),
            alpn_protocols: vec![b"h2".to_vec(), b"http/1.1".to_vec()],
        };
        (
            ListenerTls::new(TlsServerConfig::from_spec(&spec).unwrap(), mode, "ingress"),
            cert,
        )
    }

    async fn tcp_listeners() -> Listeners<HttpIngressPort> {
        let dir = restate_test_util::tempdir().unwrap();
        let mut json = serde_json::to_value(Configuration::default()).unwrap();
        json["listen-mode"] = serde_json::json!("tcp");
        json["use-random-ports"] = serde_json::json!(true);
        json["ingress"]["listen-mode"] = serde_json::json!("tcp");
        json["ingress"]["use-random-ports"] = serde_json::json!(true);
        json["admin"]["listen-mode"] = serde_json::json!("tcp");
        json["admin"]["use-random-ports"] = serde_json::json!(true);
        let config: Configuration = serde_json::from_value(json).unwrap();
        let mut book = TestAddressBook::new(dir.path().to_owned());
        book.bind_from_config(&config).await.unwrap();
        book.take_listeners::<HttpIngressPort>()
    }

    const GET_REQUEST: &[u8] = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";

    async fn first_response_line<S: AsyncReadExt + Unpin>(stream: &mut S) -> Option<String> {
        let mut buf = [0u8; 64];
        let read = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf)).await;
        match read {
            Ok(Ok(0)) | Err(_) | Ok(Err(_)) => None,
            Ok(Ok(n)) => Some(String::from_utf8_lossy(&buf[..n]).into_owned()),
        }
    }

    /// A rejecting listener must close, reset, or send a TLS alert promptly; a timeout is a failure.
    async fn assert_rejected_promptly<S: AsyncReadExt + Unpin>(stream: &mut S) {
        let mut buf = [0u8; 64];
        match tokio::time::timeout(Duration::from_secs(1), stream.read(&mut buf)).await {
            Err(_) => panic!("listener neither rejected nor closed the plaintext connection"),
            Ok(Err(_)) | Ok(Ok(0)) => {}
            Ok(Ok(n)) => {
                let response = String::from_utf8_lossy(&buf[..n]);
                assert!(!response.starts_with("HTTP/"), "{response:?}");
            }
        }
    }

    #[derive(Clone, Default)]
    struct TestMetrics {
        counters: Arc<std::sync::Mutex<std::collections::HashMap<String, u64>>>,
    }

    struct TestCounter {
        name: String,
        counters: Arc<std::sync::Mutex<std::collections::HashMap<String, u64>>>,
    }

    impl TestMetrics {
        fn install() -> Self {
            let metrics = Self::default();
            metrics::set_global_recorder(metrics.clone()).unwrap();
            metrics
        }

        fn value(&self, name: &str) -> u64 {
            self.counters
                .lock()
                .unwrap()
                .get(name)
                .copied()
                .unwrap_or(0)
        }
    }

    impl metrics::CounterFn for TestCounter {
        fn increment(&self, value: u64) {
            *self
                .counters
                .lock()
                .unwrap()
                .entry(self.name.clone())
                .or_default() += value;
        }

        fn absolute(&self, value: u64) {
            self.counters
                .lock()
                .unwrap()
                .insert(self.name.clone(), value);
        }
    }

    impl metrics::Recorder for TestMetrics {
        fn describe_counter(
            &self,
            _key: metrics::KeyName,
            _unit: Option<metrics::Unit>,
            _description: metrics::SharedString,
        ) {
        }

        fn describe_gauge(
            &self,
            _key: metrics::KeyName,
            _unit: Option<metrics::Unit>,
            _description: metrics::SharedString,
        ) {
        }

        fn describe_histogram(
            &self,
            _key: metrics::KeyName,
            _unit: Option<metrics::Unit>,
            _description: metrics::SharedString,
        ) {
        }

        fn register_counter(
            &self,
            key: &metrics::Key,
            _metadata: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            metrics::Counter::from_arc(Arc::new(TestCounter {
                name: key.name().to_owned(),
                counters: self.counters.clone(),
            }))
        }

        fn register_gauge(
            &self,
            _key: &metrics::Key,
            _metadata: &metrics::Metadata<'_>,
        ) -> metrics::Gauge {
            metrics::Gauge::noop()
        }

        fn register_histogram(
            &self,
            _key: &metrics::Key,
            _metadata: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }

    #[restate_core::test]
    async fn tls_allow_accepts_tls_and_plaintext_and_survives_early_eof() {
        let dir = restate_test_util::tempdir().unwrap();
        let (tls, cert) = test_listener_tls(dir.path(), TlsMode::Allow);
        let listeners = tcp_listeners().await;
        let address = listeners.tcp_address().unwrap();
        bootstrap_test_with_tls(
            listeners,
            MockRequestDispatcher::default(),
            IngressOptions::default(),
            Some(tls),
        )
        .await;

        // An early EOF during negotiation must not wedge or count a connection.
        drop(TcpStream::connect(address).await.unwrap());

        let mut plaintext = TcpStream::connect(address).await.unwrap();
        plaintext.write_all(GET_REQUEST).await.unwrap();
        let line = first_response_line(&mut plaintext).await.unwrap();
        assert!(line.starts_with("HTTP/1.1"), "{line}");

        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.der().clone()).unwrap();
        let client_config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(client_config));
        let tcp = TcpStream::connect(address).await.unwrap();
        let mut tls_stream = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        tls_stream.write_all(GET_REQUEST).await.unwrap();
        let line = first_response_line(&mut tls_stream).await.unwrap();
        assert!(line.starts_with("HTTP/1.1"), "{line}");
    }

    #[restate_core::test]
    async fn tls_require_rejects_plaintext() {
        let dir = restate_test_util::tempdir().unwrap();
        let (tls, _) = test_listener_tls(dir.path(), TlsMode::Require);
        let listeners = tcp_listeners().await;
        let address = listeners.tcp_address().unwrap();
        bootstrap_test_with_tls(
            listeners,
            MockRequestDispatcher::default(),
            IngressOptions::default(),
            Some(tls),
        )
        .await;

        let mut plaintext = TcpStream::connect(address).await.unwrap();
        plaintext.write_all(GET_REQUEST).await.unwrap();
        assert_rejected_promptly(&mut plaintext).await;
    }

    #[restate_core::test]
    async fn tls_stalled_negotiation_exits_on_shutdown_without_created_counter() {
        let metrics = TestMetrics::install();
        let dir = restate_test_util::tempdir().unwrap();
        let (tls, _) = test_listener_tls(dir.path(), TlsMode::Require);
        let listeners = tcp_listeners().await;
        let address = listeners.tcp_address().unwrap();
        let task = bootstrap_test_with_tls(
            listeners,
            MockRequestDispatcher::default(),
            IngressOptions::default(),
            Some(tls),
        )
        .await;

        // EOF before the first byte must not count a connection.
        drop(TcpStream::connect(address).await.unwrap());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(metrics.value(HTTP_CONNECTION_CREATED), 0);

        // A connection that stalls mid-negotiation must observe shutdown promptly.
        let _stalled = TcpStream::connect(address).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let handle = TaskCenter::cancel_task(task).expect("ingress task is running");
        tokio::time::timeout(Duration::from_secs(1), handle.cancel_and_wait())
            .await
            .expect("stalled TLS negotiation must exit promptly on shutdown")
            .expect("ingress task completes");
        assert_eq!(metrics.value(HTTP_CONNECTION_CREATED), 0);
    }

    async fn bootstrap_test(
        listeners: Listeners<HttpIngressPort>,
        mock_request_dispatcher: MockRequestDispatcher,
        ingress_options: IngressOptions,
    ) {
        bootstrap_test_with_tls(listeners, mock_request_dispatcher, ingress_options, None).await;
    }

    async fn bootstrap_test_with_tls(
        listeners: Listeners<HttpIngressPort>,
        mock_request_dispatcher: MockRequestDispatcher,
        ingress_options: IngressOptions,
        tls: Option<ListenerTls>,
    ) -> restate_core::TaskId {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        let health = Health::default();

        let replica_set_states = PartitionReplicaSetStates::default();

        let ingestion_client = IngestionClient::new(
            "testing",
            env.networking.clone(),
            env.metadata.updateable_partition_table(),
            PartitionRouting::new(replica_set_states, TaskCenter::current()),
            NonZeroUsize::new(10 * 1024 * 1024).unwrap(),
            SessionOptions::default(),
        );

        // Create the ingress and start it
        let ingress = HyperServerIngress::new(
            listeners,
            ingestion_client,
            Live::from_value(ingress_options).boxed(),
            Live::from_value(mock_schemas()),
            Arc::new(mock_request_dispatcher),
            health.ingress_status(),
        )
        .with_tls(tls);
        TaskCenter::spawn(TaskKind::SystemService, "ingress", ingress.run()).unwrap()
    }
}

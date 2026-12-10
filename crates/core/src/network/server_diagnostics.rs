// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Diagnostics for slow server shutdowns: the connections the servers of this process hold open,
//! and the requests in flight on each, with their age and whether the handler has responded.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Instant;

use hyper::body::{Body, Frame, Incoming, SizeHint};
use parking_lot::Mutex;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);
static REGISTRY: LazyLock<Mutex<Registry>> = LazyLock::new(Default::default);

#[derive(Default)]
struct Registry {
    connections: BTreeMap<u64, ConnectionEntry>,
    requests: BTreeMap<u64, RequestEntry>,
}

struct ConnectionEntry {
    server: &'static str,
    peer: String,
    accepted_at: Instant,
    requests: u64,
}

struct RequestEntry {
    connection: u64,
    path: String,
    started_at: Instant,
    responded_at: Option<Instant>,
}

/// Registers an accepted connection until it is dropped.
pub(crate) struct ConnectionGuard(u64);

impl ConnectionGuard {
    pub(crate) fn new(server: &'static str, peer: String) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        REGISTRY.lock().connections.insert(
            id,
            ConnectionEntry {
                server,
                peer,
                accepted_at: Instant::now(),
                requests: 0,
            },
        );
        Self(id)
    }

    pub(crate) fn id(&self) -> u64 {
        self.0
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        REGISTRY.lock().connections.remove(&self.0);
    }
}

/// Registers a request from its call until its handler's future or its response body is dropped.
struct RequestGuard(u64);

impl RequestGuard {
    fn new(connection: u64, path: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let mut registry = REGISTRY.lock();
        if let Some(connection) = registry.connections.get_mut(&connection) {
            connection.requests += 1;
        }
        registry.requests.insert(
            id,
            RequestEntry {
                connection,
                path: path.to_owned(),
                started_at: Instant::now(),
                responded_at: None,
            },
        );
        Self(id)
    }

    fn responded(&self) {
        if let Some(request) = REGISTRY.lock().requests.get_mut(&self.0) {
            request.responded_at = Some(Instant::now());
        }
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        REGISTRY.lock().requests.remove(&self.0);
    }
}

/// The open connections and in-flight requests of this process's servers.
pub fn report() -> String {
    let now = Instant::now();
    let registry = REGISTRY.lock();
    let mut report = format!(
        "{} open server connections, {} in-flight requests",
        registry.connections.len(),
        registry.requests.len()
    );
    for (id, connection) in &registry.connections {
        let _ = write!(
            report,
            "\n  connection {id} [{}] peer={} age_ms={} requests_total={}",
            connection.server,
            connection.peer,
            (now - connection.accepted_at).as_millis(),
            connection.requests
        );
        for request in registry.requests.values().filter(|r| r.connection == *id) {
            let _ = write!(
                report,
                "\n    {} age_ms={} {}",
                request.path,
                (now - request.started_at).as_millis(),
                match request.responded_at {
                    Some(at) =>
                        format!("responded {}ms ago, body streaming", (now - at).as_millis()),
                    None => "waiting for the handler".to_owned(),
                }
            );
        }
    }
    let orphaned = registry
        .requests
        .values()
        .filter(|r| !registry.connections.contains_key(&r.connection));
    for request in orphaned {
        let _ = write!(
            report,
            "\n  request of closed connection {}: {} age_ms={}",
            request.connection,
            request.path,
            (now - request.started_at).as_millis()
        );
    }
    report
}

/// Wraps a connection's service to register each of its requests.
#[derive(Clone)]
pub(crate) struct Tracked<S> {
    inner: S,
    connection: u64,
}

impl<S> Tracked<S> {
    pub(crate) fn new(inner: S, connection: u64) -> Self {
        Self { inner, connection }
    }
}

impl<S, B> hyper::service::Service<http::Request<Incoming>> for Tracked<S>
where
    S: hyper::service::Service<http::Request<Incoming>, Response = hyper::Response<B>>,
    S::Future: Send + 'static,
    B: Body + Send + 'static,
{
    type Response = hyper::Response<TrackedBody<B>>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn call(&self, request: http::Request<Incoming>) -> Self::Future {
        let guard = RequestGuard::new(self.connection, request.uri().path());
        let response = self.inner.call(request);
        Box::pin(async move {
            let response = response.await?;
            guard.responded();
            Ok(response.map(|body| TrackedBody {
                inner: Box::pin(body),
                _guard: guard,
            }))
        })
    }
}

/// A response body that keeps its request registered until it is dropped.
pub(crate) struct TrackedBody<B> {
    inner: Pin<Box<B>>,
    _guard: RequestGuard,
}

impl<B: Body> Body for TrackedBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.inner.as_mut().poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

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
use std::marker::PhantomData;
use std::num::IntErrorKind;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::{Request, Response};
use http_body::Body;
use http_body_util::Limited;
use pin_project_lite::pin_project;
use tower::{Layer, Service};

use crate::handler::error::HandlerError;

/// Enforces a maximum request body size and responds with [`HandlerError::PayloadTooLarge`]
/// so both declared `Content-Length` rejections and streamed overflows share the same
/// ingress error envelope and `x-restate-error-source` header.
#[derive(Debug, Clone, Copy)]
pub struct RequestBodyLimitLayer {
    limit: usize,
}

impl RequestBodyLimitLayer {
    pub fn new(limit: usize) -> Self {
        Self { limit }
    }
}

impl<S> Layer<S> for RequestBodyLimitLayer {
    type Service = RequestBodyLimit<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RequestBodyLimit {
            inner,
            limit: self.limit,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RequestBodyLimit<S> {
    inner: S,
    limit: usize,
}

fn exceeds_limit<B: Body>(req: &Request<B>, limit: usize) -> bool {
    let limit = limit as u64;
    if req.body().size_hint().lower() > limit {
        return true;
    }
    req.headers()
        .get_all(http::header::CONTENT_LENGTH)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .any(|raw| match raw.trim().parse::<u64>() {
            Ok(len) => len > limit,
            Err(err) => *err.kind() == IntErrorKind::PosOverflow,
        })
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for RequestBodyLimit<S>
where
    S: Service<Request<Limited<ReqBody>>, Response = Response<ResBody>>,
    ReqBody: Body,
    ResBody: Body + Default + From<Bytes>,
{
    type Response = Response<ResBody>;
    type Error = S::Error;
    type Future = ResponseFuture<S::Future, ResBody>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
        if exceeds_limit(&req, self.limit) {
            return ResponseFuture {
                state: ResponseState::PayloadTooLarge {
                    _marker: PhantomData,
                },
            };
        }

        let limit = self.limit;
        let req = req.map(|body| Limited::new(body, limit));
        ResponseFuture {
            state: ResponseState::Called {
                fut: self.inner.call(req),
            },
        }
    }
}

pin_project! {
    pub struct ResponseFuture<F, B> {
        #[pin]
        state: ResponseState<F, B>,
    }
}

pin_project! {
    #[project = ResponseStateProj]
    enum ResponseState<F, B> {
        Called {
            #[pin]
            fut: F,
        },
        PayloadTooLarge {
            _marker: PhantomData<fn() -> B>,
        },
    }
}

impl<F, B, E> Future for ResponseFuture<F, B>
where
    F: Future<Output = Result<Response<B>, E>>,
    B: Body + Default + From<Bytes>,
{
    type Output = Result<Response<B>, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.project().state.project() {
            ResponseStateProj::Called { fut } => fut.poll(cx),
            ResponseStateProj::PayloadTooLarge { .. } => {
                Poll::Ready(Ok(HandlerError::PayloadTooLarge.into_response()))
            }
        }
    }
}

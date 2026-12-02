// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::NonZeroU32;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use futures::Stream;
use metrics::{Counter, counter};
use tokio::time::{Instant, Sleep, sleep_until};

use crate::TokenBucket;
use crate::metric_definitions::{INVOKER_ACTION_THROTTLED, INVOKER_ACTION_THROTTLING_WAIT_MICROS};

struct Throttle {
    bucket: TokenBucket,
    throttled: Counter,
    wait_micros: Counter,
}

impl Throttle {
    /// Takes one action token, borrowing it if the bucket is empty, and returns how long the
    /// action has to wait for it.
    fn take_token(&self) -> Option<Duration> {
        // One token never exceeds the bucket's burst, so this can't fail.
        let wait = self
            .bucket
            .consume_with_borrow(NonZeroU32::MIN)
            .ok()
            .flatten()?;
        self.throttled.increment(1);
        self.wait_micros.increment(wait.as_micros() as u64);
        Some(wait)
    }
}

pin_project_lite::pin_project! {
    /// Throttles every item of the inner stream by one action token, and records how often and
    /// how long items wait for a token.
    pub(super) struct ActionThrottledStream<S: Stream> {
        #[pin]
        inner: S,
        throttle: Option<Throttle>,
        #[pin]
        delay: Option<Sleep>,
        pending_item: Option<S::Item>,
    }
}

impl<S: Stream> ActionThrottledStream<S> {
    pub(super) fn new(inner: S, bucket: Option<TokenBucket>) -> Self {
        let throttle = bucket.map(|bucket| Throttle {
            bucket,
            throttled: counter!(INVOKER_ACTION_THROTTLED),
            wait_micros: counter!(INVOKER_ACTION_THROTTLING_WAIT_MICROS),
        });
        Self::with_throttle(inner, throttle)
    }

    fn with_throttle(inner: S, throttle: Option<Throttle>) -> Self {
        Self {
            inner,
            throttle,
            delay: None,
            pending_item: None,
        }
    }

    pub(super) fn inner(&self) -> &S {
        &self.inner
    }

    /// Bypasses throttling.
    pub(super) fn inner_pin_mut(self: Pin<&mut Self>) -> Pin<&mut S> {
        self.project().inner
    }
}

impl<S: Stream> Stream for ActionThrottledStream<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let coop = ready!(tokio::task::coop::poll_proceed(cx));

        if this.pending_item.is_none() {
            let item = ready!(this.inner.as_mut().poll_next(cx));
            let wait = match (&item, this.throttle) {
                (Some(_), Some(throttle)) => throttle.take_token(),
                _ => None,
            };
            let Some(wait) = wait else {
                coop.made_progress();
                return Poll::Ready(item);
            };
            *this.pending_item = item;
            let deadline = Instant::now() + wait;
            match this.delay.as_mut().as_pin_mut() {
                Some(delay) => delay.reset(deadline),
                None => this.delay.set(Some(sleep_until(deadline))),
            }
        }

        if let Some(delay) = this.delay.as_pin_mut() {
            ready!(delay.poll(cx));
        }
        coop.made_progress();
        Poll::Ready(this.pending_item.take())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use futures::{FutureExt, StreamExt, stream};
    use gardal::{Limit, TokioClock};

    #[restate_core::test(start_paused = true)]
    async fn records_throttled_actions() {
        let throttled = Arc::new(AtomicU64::new(0));
        let wait_micros = Arc::new(AtomicU64::new(0));
        let limit =
            Limit::per_second_and_burst(NonZeroU32::new(1).unwrap(), NonZeroU32::new(3).unwrap());
        let throttle = Throttle {
            bucket: TokenBucket::new(limit, TokioClock),
            throttled: Counter::from_arc(Arc::clone(&throttled)),
            wait_micros: Counter::from_arc(Arc::clone(&wait_micros)),
        };

        let mut items = pin!(ActionThrottledStream::with_throttle(
            stream::iter(1..=5u32),
            Some(throttle),
        ));
        // The burst of 3 passes immediately.
        for i in 1..=3 {
            assert_eq!(items.as_mut().next().now_or_never(), Some(Some(i)));
        }
        // The 4th action waits one second for its token. Nobody reads it for ten seconds, as
        // under invoker backpressure; only the second counts as throttling.
        assert_eq!(items.as_mut().next().now_or_never(), None);
        tokio::time::sleep(Duration::from_secs(10)).await;
        // By now the bucket has refilled, so the 5th action passes without waiting.
        assert_eq!(items.collect::<Vec<_>>().await, vec![4, 5]);
        assert_eq!(throttled.load(Ordering::Relaxed), 1);
        let wait_micros = wait_micros.load(Ordering::Relaxed);
        assert!(
            (999_000..=1_001_000).contains(&wait_micros),
            "wait_micros = {wait_micros}"
        );

        let unthrottled = ActionThrottledStream::new(stream::iter(1..=5u32), None);
        assert!(unthrottled.throttle.is_none());
        assert_eq!(unthrottled.collect::<Vec<_>>().await, vec![1, 2, 3, 4, 5]);
    }
}

// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::{NonZeroU32, NonZeroUsize};

use serde::{Deserialize, Serialize};
use serde_with::serde_as;

use restate_memory::NonZeroByteCount;
use restate_util_time::{FriendlyDuration, NonZeroFriendlyDuration};

/// h2's own default; smaller budgets weaken the protection against peers that
/// fragment their payload into many tiny DATA frames.
const MIN_DATA_FRAME_BUDGET: usize = 25_600;

/// Lower bound for `http2-max-connection-age`. The age is counted from when the
/// connection is created, before the handshake, so it must comfortably outlive
/// the connect timeout to be reused at all instead of degrading into roughly
/// one connection per request.
const MIN_HTTP2_MAX_CONNECTION_AGE: std::time::Duration = std::time::Duration::from_secs(30);

/// # HTTP client options
#[derive(Debug, Clone, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(rename = "HttpClientOptions", default))]
#[builder(default)]
#[serde(rename_all = "kebab-case")]
pub struct HttpOptions {
    /// # HTTP/2 Keep-alive
    ///
    /// Configuration for the HTTP/2 keep-alive mechanism, using PING frames.
    #[serde(flatten)]
    pub http_keep_alive_options: Http2KeepAliveOptions,
    /// # Proxy URI
    ///
    /// A URI, such as `http://127.0.0.1:10001`, of a server to which all invocations should be sent, with the `Host` header set to the deployment URI.
    /// HTTPS proxy URIs are supported, but only HTTP endpoint traffic will be proxied currently.
    /// Can be overridden by the `HTTP_PROXY` environment variable.
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub http_proxy: Option<String>,

    /// # No proxy
    ///
    /// IP subnets, addresses, and domain names eg `localhost,restate.dev,127.0.0.1,::1,192.168.1.0/24` that should not be proxied by the http_proxy.
    /// IP addresses must not have ports, and IPv6 addresses must not be wrapped in '[]'.
    /// Subdomains are also matched. An entry “*” matches all hostnames.
    /// Can be overridden by the `NO_PROXY` environment variable, which supports comma separated values.
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub no_proxy: Option<NoProxy>,

    /// # Connect timeout
    ///
    /// How long to wait for a TCP connection to be established before considering
    /// it a failed attempt.
    pub connect_timeout: NonZeroFriendlyDuration,

    /// # HTTP/2 Initial Max Send Streams
    ///
    /// Sets the initial maximum of locally initiated (send) streams.
    ///
    /// This value will be overwritten by the value included in the initial
    /// SETTINGS frame received from the peer as part of a [connection preface].
    ///
    /// Note: This value is capped by [`Self::streams_per_connection_limit`]
    ///
    /// Default: None
    ///
    /// **NOTE**: Setting this value to None (default) users the default
    /// recommended value from HTTP2 specs
    pub http2_initial_max_send_streams: Option<NonZeroU32>,

    /// Upper bound on the per-connection max-send-streams.
    ///
    /// Caps the remote server's advertised `max_concurrent_streams`.
    ///
    /// A high number of concurrent streams per connection works
    /// poorly with L4 load balancers because streams are not balanced across
    /// backends.
    ///
    /// Since v1.7.0
    ///
    /// Default: 128
    pub http2_streams_per_connection_limit: NonZeroUsize,

    /// # HTTP/2 Idle Connection Timeout
    ///
    /// How long a connection can be idle before it is evicted
    /// and closed. Set to `0` to disable eviction.
    ///
    /// Since: v1.7.0
    ///
    /// Default: 5 minutes
    pub http2_idle_connection_timeout: FriendlyDuration,

    /// # HTTP/2 Max Connection Age
    ///
    /// Maximum age of a connection to an HTTP deployment before it is retired
    /// from the connection pool. Once a connection reaches this age no new
    /// streams are opened on it; in-flight invocations complete on it and the
    /// connection then closes gracefully. The next request opens a fresh
    /// connection.
    ///
    /// Useful behind an L4 load balancer (for example a Kubernetes `ClusterIP`
    /// service), where long-lived connections stay pinned to the backends that
    /// existed when they were opened and newly added backends receive no
    /// traffic until a new connection is made.
    ///
    /// A retired connection stays open until its longest in-flight request
    /// completes, so a max age close to how long requests stay open leaves
    /// many connections open to the deployment at once. Choose a value of at
    /// least 10x the longest time a single request to your deployment usually
    /// stays open, that is how long handlers run before they complete or
    /// suspend (not the end-to-end invocation duration, which can include
    /// suspensions). Raise it if your requests commonly stay open for longer
    /// than ~30 seconds.
    ///
    /// Set to `0` to disable age-based retirement, so connections live until
    /// they are idle or closed by the peer. Consider this if your deployment
    /// is not behind an L4 load balancer whose backends change over time.
    ///
    /// The minimum supported non-zero value is 30 seconds, to avoid excessive
    /// connection churn. Any non-zero value below this is raised to 30 seconds
    /// automatically.
    ///
    /// Since: v1.8.2
    ///
    /// Default: 5 minutes
    http2_max_connection_age: FriendlyDuration,

    /// # HTTP/2 Max Connection Age Jitter
    ///
    /// Fractional jitter added to `http2-max-connection-age`, expressed as a
    /// fraction of the age (e.g. 0.1 = up to +10%). The jitter is drawn once
    /// per connection when it is created, so connections opened at the same
    /// time do not all retire at once.
    ///
    /// Only meaningful when `http2-max-connection-age` is non-zero.
    ///
    /// Since: v1.8.2
    ///
    /// Default: 0.1 (10% of http2-max-connection-age)
    pub http2_max_connection_age_jitter: f32,

    /// # HTTP/2 initial stream window size
    ///
    /// Initial flow-control window (in bytes) for received data on each HTTP/2
    /// stream in the connection pool. Valid range: 65535 B .. 2 GiB.
    ///
    /// Since: v1.7.0
    ///
    /// Default: 2 MiB
    http2_initial_stream_window_size: NonZeroByteCount,

    /// # HTTP/2 initial connection window size
    ///
    /// Initial connection-level flow-control window (in bytes) for received
    /// data. Should be >= the per-stream window. Valid range: 65535 B .. 2 GiB.
    ///
    /// Since: v1.7.0
    ///
    /// Default: 5 MiB
    http2_initial_connection_window_size: NonZeroByteCount,

    /// # HTTP/2 max frame size
    ///
    /// Largest HTTP/2 DATA frame payload (in bytes) this client will accept.
    /// Must be within 16 KiB .. 16 MiB (h2 protocol limits).
    ///
    /// Since: v1.7.0
    ///
    /// Default: 16 KiB
    http2_max_frame_size: NonZeroByteCount,

    /// # HTTP/2 DATA frame budget
    ///
    /// Connection-level budget (in bytes) for HTTP/2 DATA framing overhead.
    ///
    /// HTTP/2 flow control limits DATA payload bytes, but it does not limit the number of frames carrying those bytes.
    /// A peer could fragment data into many tiny frames, causing disproportionate memory usage from queued events and
    /// slab entries while remaining within the flow-control windows.
    ///
    /// Values below 25 KiB (25600 B) are raised to 25600 B.
    ///
    /// Since v1.7.5
    ///
    /// Default: 1 MiB
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    http2_data_frame_budget: Option<NonZeroByteCount>,
}

impl Default for HttpOptions {
    fn default() -> Self {
        Self {
            http_keep_alive_options: Http2KeepAliveOptions::default(),
            http_proxy: None,
            no_proxy: None,
            connect_timeout: NonZeroFriendlyDuration::from_secs_unchecked(10),
            http2_initial_max_send_streams: None,
            http2_streams_per_connection_limit: NonZeroUsize::new(128).unwrap(),
            http2_idle_connection_timeout: FriendlyDuration::from_secs(300),
            http2_max_connection_age: FriendlyDuration::from_secs(300),
            http2_max_connection_age_jitter: 0.1,
            http2_initial_stream_window_size: NonZeroByteCount::new(
                NonZeroUsize::new(2 * 1024 * 1024).unwrap(),
            ),
            http2_initial_connection_window_size: NonZeroByteCount::new(
                NonZeroUsize::new(5 * 1024 * 1024).unwrap(),
            ),
            http2_max_frame_size: NonZeroByteCount::new(NonZeroUsize::new(16 * 1024).unwrap()),
            http2_data_frame_budget: None,
        }
    }
}

impl HttpOptions {
    pub fn initial_stream_window_size(&self) -> u32 {
        u32::try_from(self.http2_initial_stream_window_size.as_usize())
            .unwrap_or(u32::MAX)
            .clamp(65_535, 2_147_483_647)
    }

    pub fn initial_connection_window_size(&self) -> u32 {
        u32::try_from(self.http2_initial_connection_window_size.as_usize())
            .unwrap_or(u32::MAX)
            .clamp(65_535, 2_147_483_647)
    }

    pub fn max_frame_size(&self) -> u32 {
        u32::try_from(self.http2_max_frame_size.as_usize())
            .unwrap_or(u32::MAX)
            .clamp(16_384, 16_777_215)
    }

    /// Configured max connection age, raised to at least 30 seconds. `None`
    /// when set to `0` (no age-based eviction).
    pub fn http2_max_connection_age(&self) -> Option<std::time::Duration> {
        (!self.http2_max_connection_age.is_zero()).then(|| {
            self.http2_max_connection_age
                .to_std()
                .max(MIN_HTTP2_MAX_CONNECTION_AGE)
        })
    }

    pub fn data_frame_budget(&self) -> usize {
        self.http2_data_frame_budget
            .map(|v| v.as_usize())
            .unwrap_or_else(|| 1024 * 1024) // 1MiB
            .max(MIN_DATA_FRAME_BUDGET)
    }
}

/// NO_PROXY can be provided as either a comma-separated string `example.com,::1,localhost`, or a list of strings `["example.com", "::1", "localhost"]`
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum NoProxy {
    // no_proxy was an array pre 1.6, so for backwards compatibility we will continue to accept that
    List(Vec<String>),
    CommaSeparated(String),
}

/// # HTTP/2 Keep alive options
///
/// Configuration for the HTTP/2 keep-alive mechanism, using PING frames.
///
/// Please note: most gateways don't propagate the HTTP/2 keep-alive between downstream and upstream hosts.
/// In those environments, you need to make sure the gateway can detect a broken connection to the upstream deployment(s).
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(default))]
#[serde(rename_all = "kebab-case")]
pub struct Http2KeepAliveOptions {
    /// # HTTP/2 Keep-alive interval
    ///
    /// Sets an interval for HTTP/2 PING frames should be sent to keep a
    /// connection alive. This governs connections to HTTP deployments as well as
    /// to the AWS Lambda API.
    ///
    /// `0` disables keep-alive pings entirely. Defaults to `40s`.
    ///
    /// You should set this timeout with a value lower than the `abort_timeout`.
    pub http2_keep_alive_interval: FriendlyDuration,

    /// # HTTP/2 Keep-Alive Timeout
    ///
    /// Sets a timeout for receiving an acknowledgement of the keep-alive ping.
    /// This governs connections to HTTP deployments as well as to the AWS Lambda API.
    ///
    /// If the ping is not acknowledged within the timeout, the connection will
    /// be closed.
    ///
    /// Only meaningful when `http2-keep-alive-interval` is not zero. Defaults to 20 s.
    pub http2_keep_alive_timeout: NonZeroFriendlyDuration,

    /// # HTTP/2 Keep-Alive Jitter
    ///
    /// Fractional jitter added to `http2-keep-alive-interval`, expressed as a fraction
    /// of the interval (e.g. 0.1 = up to +10%, 1.0 = up to +100%).
    ///
    /// Applies only to connections to HTTP deployments; pings to the AWS Lambda
    /// API use the exact interval.
    ///
    /// Default 0.2 (20% of http2-keep-alive-interval)
    pub http2_keep_alive_jitter: f32,
}

impl Default for Http2KeepAliveOptions {
    fn default() -> Self {
        Self {
            http2_keep_alive_interval: FriendlyDuration::from_secs(40),
            http2_keep_alive_timeout: NonZeroFriendlyDuration::from_secs_unchecked(20),
            http2_keep_alive_jitter: 0.2,
        }
    }
}

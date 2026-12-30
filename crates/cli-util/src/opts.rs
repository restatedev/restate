// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::NonZeroUsize;
use std::time::Duration;

use clap::{Args, ValueEnum};
use clap_verbosity_flag::{LogLevel, VerbosityFilter};
use cling::Collect;

use restate_types::net::connect_opts::{
    CommonClientConnectionOptions, GrpcConnectionOptions, Http2FlowControl, MESSAGE_SIZE_OVERHEAD,
};

const DEFAULT_CONNECT_TIMEOUT: u64 = 3_000;
const DEFAULT_REQUEST_TIMEOUT: u64 = 13_000;

#[derive(ValueEnum, Clone, Copy, Default, PartialEq, Eq)]
pub enum TableStyle {
    #[default]
    /// No borders, condensed layout
    Compact,
    /// UTF8 borders, good for multiline text
    Borders,
}

#[derive(ValueEnum, Clone, Copy, Eq, PartialEq, Default, Debug)]
#[clap(rename_all = "kebab-case")]
pub enum ColorMode {
    /// Colorize when the output stream is a terminal (honors NO_COLOR / CLICOLOR_FORCE / TERM)
    #[default]
    Auto,
    /// Always colorize, even when piped
    Always,
    /// Never colorize
    Never,
}

#[derive(ValueEnum, Clone, Copy, Eq, PartialEq, Default, Debug)]
#[clap(rename_all = "kebab-case")]
pub enum TimeFormat {
    /// Human friendly timestamps and durations
    #[default]
    Human,
    /// RFC-3339/ISO-8601 formatted (1996-12-19T16:39:57-08:00)
    Iso8601,
    /// RFC-2822 formatted (Tue, 1 Jul 2003 10:52:37 +0200)
    Rfc2822,
}

/// Silent (no) logging by default in CLI
#[derive(Clone, Default)]
pub(crate) struct Quiet;
impl LogLevel for Quiet {
    fn default_filter() -> VerbosityFilter {
        VerbosityFilter::Error
    }

    fn verbose_long_help() -> Option<&'static str> {
        None
    }

    fn quiet_help() -> Option<&'static str> {
        Some("Decrease logging verbosity")
    }

    fn quiet_long_help() -> Option<&'static str> {
        None
    }
}

#[derive(Args, Clone, Default)]
pub(crate) struct UiOpts {
    /// Which table output style to use
    #[arg(long, default_value = "compact", global = true)]
    pub table_style: TableStyle,

    /// How timestamps and durations are rendered
    #[arg(long, default_value = "human", global = true)]
    pub time_format: TimeFormat,
}

#[derive(Args, Clone, Default)]
pub(crate) struct ConfirmMode {
    /// Apply changes without asking for confirmation, and never prompt for other input.
    /// Implied when the 'CI' env variable is set.
    #[arg(name = "yes", long, short, global = true, display_order = 0)]
    pub yes: bool,

    /// Never prompt for interactive input; fail instead of waiting.
    /// Implied by --json, when stdin is not a terminal, or when the 'CI' env variable is set.
    #[arg(long, global = true)]
    pub non_interactive: bool,
}

#[derive(Args, Clone, Default)]
pub(crate) struct OutputOpts {
    /// Print the output (or the error) as one JSON document on stdout, for agents and scripts.
    /// Diagnostics go to stderr. Implies --non-interactive, but not --yes.
    #[arg(long, global = true, display_order = 0)]
    pub json: bool,

    /// When to colorize output.
    #[arg(long, value_enum, default_value = "auto", global = true)]
    pub color: ColorMode,
}

#[derive(Args, Clone)]
pub struct NetworkOpts {
    /// Connection timeout for network calls, in milliseconds.
    #[arg(long, default_value_t = DEFAULT_CONNECT_TIMEOUT, global = true)]
    pub connect_timeout: u64,
    /// Overall request timeout for network calls, in milliseconds.
    #[arg(long, default_value_t = DEFAULT_REQUEST_TIMEOUT, global = true)]
    pub request_timeout: u64,
    /// If true, the server's certificate will not be checked for validity. This will make your HTTPS connections
    /// insecure
    #[arg[long = "insecure-skip-tls-verify", default_value_t = false, global = true]]
    pub insecure_skip_tls_verify: bool,
    /// Caps the size of a message accepted from a server. Unset, any message
    /// gRPC can carry is accepted; memory is only allocated for each message as
    /// it arrives.
    #[arg[long, global = true, hide = true]]
    pub message_size_limit: Option<NonZeroUsize>,
}

/// The largest message gRPC can carry: its length prefix has 32 bits.
const GRPC_MAX_MESSAGE_SIZE: NonZeroUsize = NonZeroUsize::new(u32::MAX as usize).unwrap();

impl Default for NetworkOpts {
    fn default() -> Self {
        Self {
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            insecure_skip_tls_verify: false,
            message_size_limit: None,
        }
    }
}

impl GrpcConnectionOptions for NetworkOpts {
    fn message_size_limit(&self) -> NonZeroUsize {
        self.message_size_limit
            .map_or(GRPC_MAX_MESSAGE_SIZE, |limit| {
                limit.saturating_add(MESSAGE_SIZE_OVERHEAD)
            })
    }
}

impl CommonClientConnectionOptions for NetworkOpts {
    fn connect_timeout(&self) -> Duration {
        Duration::from_millis(self.connect_timeout)
    }

    fn request_timeout(&self) -> Option<Duration> {
        Some(Duration::from_millis(self.request_timeout))
    }

    fn keep_alive_interval(&self) -> Duration {
        Duration::from_secs(60)
    }

    fn keep_alive_timeout(&self) -> Duration {
        Duration::from_millis(self.connect_timeout)
    }

    fn http2_flow_control(&self) -> Http2FlowControl {
        Http2FlowControl::Adaptive
    }
}

/// Options every command accepts. Listed under their own heading in `--help`, after the
/// command's own options.
#[derive(Args, Collect, Clone, Default)]
#[command(next_help_heading = "Global options")]
pub struct CommonOpts {
    // `--yes` and `--json` are listed first in `--help` (see `display_order`), so they are
    // easy to spot for agents and scripts.
    #[clap(flatten)]
    pub(crate) confirm: ConfirmMode,
    #[clap(flatten)]
    pub(crate) output: OutputOpts,
    #[clap(flatten)]
    pub(crate) verbose: clap_verbosity_flag::Verbosity<Quiet>,
    #[clap(flatten)]
    pub(crate) ui: UiOpts,
    #[clap(flatten)]
    pub(crate) network: NetworkOpts,
}

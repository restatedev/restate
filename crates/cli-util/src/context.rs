// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Global CLI configuration context.
//!
//! The [`CliContext`] manages global settings that affect CLI behavior:
//! - Color detection and enforcement
//! - Table styling preferences
//! - Time format preferences
//! - Auto-confirmation mode
//! - Network timeouts
//!
//! # Initialization
//!
//! Initialize the context once at CLI startup:
//!
//! ```ignore
//! use restate_cli_util::{CliContext, CommonOpts};
//!
//! fn main() {
//!     let opts = CommonOpts::parse();
//!     CliContext::new(opts).set_as_global();
//!     
//!     // Now all cli-util functions will use these settings
//! }
//! ```
//!
//! # Color Detection
//!
//! Colors are automatically detected based on:
//! 1. `NO_COLOR` environment variable (any value except "0" disables colors)
//! 2. `TERM` environment variable (colors disabled if "dumb")
//! 3. TTY detection (colors disabled if stdout is not a terminal)
//! 4. `CLICOLOR_FORCE` environment variable (overrides all above if set)

use std::io::IsTerminal;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arc_swap::ArcSwap;
use clap_verbosity_flag::log::LevelFilter;
use tracing::warn;
use tracing_log::AsTrace;

use crate::opts::{
    ColorMode, CommonOpts, ConfirmMode, NetworkOpts, TableStyle, TimeFormat, UiOpts,
};
use crate::os_env::OsEnv;

static GLOBAL_CLI_CONTEXT: OnceLock<ArcSwap<CliContext>> = OnceLock::new();

/// Global configuration for CLI behavior.
///
/// This struct holds all the settings that affect how the CLI operates:
/// output styling, time formatting, confirmations, and network settings.
///
/// Access the global instance via [`CliContext::get()`]. Initialize it
/// once at startup with [`CliContext::new()`] followed by [`set_as_global()`].
pub struct CliContext {
    confirm_mode: ConfirmMode,
    ui: UiOpts,
    pub network: NetworkOpts,
    colors_enabled: bool,
    stderr_colors_enabled: bool,
    json_output: bool,
    non_interactive: bool,
    verbose: bool,
    /// The `CI` environment variable is set to a truthy value.
    ci: bool,
}

impl Default for CliContext {
    fn default() -> Self {
        Self {
            confirm_mode: Default::default(),
            ui: Default::default(),
            network: Default::default(),
            colors_enabled: true,
            stderr_colors_enabled: resolve_colors(
                ColorMode::Auto,
                &OsEnv::default(),
                std::io::stderr().is_terminal(),
            ),
            json_output: false,
            non_interactive: false,
            verbose: false,
            ci: false,
        }
    }
}

impl CliContext {
    /// Create a new CLI context from command-line options.
    ///
    /// This initializes color detection and logging. Nothing is loaded from `.env` files.
    /// Call [`set_as_global()`] after creation to make it the global context.
    pub fn new(opts: CommonOpts) -> Self {
        let os_env = OsEnv::default();
        Self::with_env(&os_env, opts)
    }

    /// Create a CLI context with a custom environment (for testing).
    ///
    /// In tests, use this to inject mock environment variables.
    pub fn with_env(os_env: &OsEnv, opts: CommonOpts) -> Self {
        let ctx = Self::build(os_env, &opts);

        // Setup logging from env and from -v .. -vvvv
        if let Err(err) = tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_max_level(opts.verbose.log_level_filter().as_trace())
            .with_ansi(ctx.colors_enabled)
            .try_init()
        {
            warn!("Failed to initialize tracing subscriber: {}", err);
        }

        ctx
    }

    /// Like [`new`](Self::new), but skips installing a tracing subscriber.
    ///
    /// Use this when the application manages its own tracing setup (e.g. via
    /// `restate_tracing_instrumentation`) but still wants CLI color detection,
    /// table styling, and other UI features.
    pub fn new_without_tracing(opts: CommonOpts) -> Self {
        let os_env = OsEnv::default();
        Self::build(&os_env, &opts)
    }

    /// Core builder: color detection and UI setup without tracing.
    fn build(os_env: &OsEnv, opts: &CommonOpts) -> Self {
        let colorful = resolve_colors(opts.output.color, os_env, std::io::stdout().is_terminal());
        let stderr_colorful =
            resolve_colors(opts.output.color, os_env, std::io::stderr().is_terminal());

        // Ensure we follows our colorful setting in our console utilities
        // without passing the environment around.
        dialoguer::console::set_colors_enabled(colorful);
        dialoguer::console::set_colors_enabled_stderr(colorful);

        // Non-interactive when explicitly requested, when JSON output is selected
        // (a prompt would corrupt/block the stream), when stdin isn't a terminal
        // (e.g. piped/CI), or when the CI env variable is set.
        let ci = os_env.get("CI").is_some_and(|v| is_truthy(&v));
        let non_interactive = opts.confirm.non_interactive
            || opts.output.json
            || !std::io::stdin().is_terminal()
            || ci;
        let verbose = matches!(
            opts.verbose.log_level_filter(),
            LevelFilter::Warn | LevelFilter::Info | LevelFilter::Debug | LevelFilter::Trace
        );

        Self {
            confirm_mode: opts.confirm.clone(),
            ui: opts.ui.clone(),
            network: opts.network.clone(),
            colors_enabled: colorful,
            stderr_colors_enabled: stderr_colorful,
            json_output: opts.output.json,
            non_interactive,
            verbose,
            ci,
        }
    }

    /// Get a reference to the global CLI context.
    ///
    /// Returns a default context if none has been set. In production code,
    /// always call [`set_as_global()`] before using this.
    pub fn get() -> arc_swap::Guard<Arc<CliContext>> {
        GLOBAL_CLI_CONTEXT.get_or_init(Default::default).load()
    }

    /// Set this context as the global instance.
    ///
    /// This should be called once at CLI startup, after parsing options.
    /// Subsequent calls will update the global context.
    pub fn set_as_global(self) {
        GLOBAL_CLI_CONTEXT
            .get_or_init(Default::default)
            .store(Arc::new(self));
    }

    /// Whether confirmations should be automatically accepted.
    ///
    /// Returns `true` if:
    /// - `--yes` / `-y` flag was passed
    /// - `CI` environment variable is set (to anything but empty, `false` or `0`)
    pub fn auto_confirm(&self) -> bool {
        self.confirm_mode.yes || self.ci
    }

    /// Get the user's preferred table style.
    ///
    /// - `Compact`: No borders, condensed layout (default)
    /// - `Borders`: UTF-8 borders, good for multiline content
    pub fn table_style(&self) -> TableStyle {
        self.ui.table_style
    }

    /// Get the user's preferred time format.
    ///
    /// - `Human`: "5 minutes ago" (default)
    /// - `Iso8601`: "2024-01-15T10:30:00Z"
    /// - `Rfc2822`: "Mon, 15 Jan 2024 10:30:00 +0000"
    pub fn time_format(&self) -> TimeFormat {
        self.ui.time_format
    }

    /// Whether colors and styling should be used in output.
    ///
    /// This is determined by color detection at context creation time.
    pub fn colors_enabled(&self) -> bool {
        self.colors_enabled
    }

    /// Whether colors and styling should be used in stderr output (such as errors).
    pub fn stderr_colors_enabled(&self) -> bool {
        self.stderr_colors_enabled
    }

    /// Whether command output should be rendered as JSON (`--json`) rather than
    /// human-readable tables.
    pub fn json_output(&self) -> bool {
        self.json_output
    }

    /// Whether increased verbosity (`-v` or higher) was requested.
    pub fn verbose(&self) -> bool {
        self.verbose
    }

    /// Whether interactive prompts are allowed.
    ///
    /// Returns `false` when `--non-interactive` or `--json` was passed, when stdin is
    /// not a terminal, or when the `CI` environment variable is on — in which case
    /// prompts must fail fast instead of blocking.
    pub fn is_interactive(&self) -> bool {
        !self.non_interactive
    }

    /// Whether the command may ask for input (a selection or a text value). Like
    /// [`is_interactive`](Self::is_interactive), but also `false` with `--yes`
    /// ([`auto_confirm`](Self::auto_confirm)), which promises the command never waits
    /// for input.
    pub fn can_prompt(&self) -> bool {
        self.is_interactive() && !self.auto_confirm()
    }

    /// Get the connection timeout for network requests.
    pub fn connect_timeout(&self) -> std::time::Duration {
        Duration::from_millis(self.network.connect_timeout)
    }

    /// Get the overall request timeout for network requests.
    pub fn request_timeout(&self) -> std::time::Duration {
        Duration::from_millis(self.network.request_timeout)
    }

    /// Whether TLS certificate verification should be skipped.
    pub fn insecure_skip_tls_verify(&self) -> bool {
        self.network.insecure_skip_tls_verify
    }
}

/// Resolve whether color output should be enabled for a stream (`--color` takes
/// precedence over `CLICOLOR_FORCE` / `NO_COLOR` / `TERM` / TTY detection).
fn resolve_colors(color: ColorMode, os_env: &OsEnv, is_terminal: bool) -> bool {
    match color {
        ColorMode::Never => false,
        ColorMode::Always => true,
        ColorMode::Auto => {
            if os_env.get("CLICOLOR_FORCE").is_some_and(|x| x != "0") {
                return true;
            }
            let should_color = os_env.get("NO_COLOR").is_none_or(|x| x == "0");
            let smart_term = os_env.get("TERM").is_none_or(|x| x != "dumb");
            is_terminal && smart_term && should_color
        }
    }
}

/// Whether an environment flag like `CI` is on. CI providers set it to `true` (e.g.
/// GitHub Actions: "Always set to `true`"), so empty, `false` and `0` count as off.
fn is_truthy(value: &str) -> bool {
    !matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "" | "false" | "0"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_with(pairs: &[(&'static str, &str)]) -> OsEnv<'static> {
        let mut env = OsEnv::default();
        for &(k, v) in pairs {
            env.insert(k, v.to_string());
        }
        env
    }

    #[test]
    fn resolve_colors_respects_mode_env_and_tty() {
        let xterm = env_with(&[("TERM", "xterm-256color")]);
        assert!(!resolve_colors(ColorMode::Auto, &xterm, false));
        assert!(resolve_colors(ColorMode::Auto, &xterm, true));

        // Explicit --color never overrides TTY and CLICOLOR_FORCE.
        let forced = env_with(&[("TERM", "xterm-256color"), ("CLICOLOR_FORCE", "1")]);
        assert!(!resolve_colors(ColorMode::Never, &forced, true));
        assert!(!resolve_colors(ColorMode::Never, &xterm, false));

        // Explicit --color always overrides NO_COLOR, TERM=dumb, and non-TTY.
        let suppressed = env_with(&[("NO_COLOR", "1"), ("TERM", "dumb")]);
        assert!(resolve_colors(ColorMode::Always, &suppressed, false));

        // Auto honors NO_COLOR (non-"0" disables, "0" allows) and TERM=dumb.
        assert!(!resolve_colors(
            ColorMode::Auto,
            &env_with(&[("NO_COLOR", "1")]),
            true
        ));
        assert!(resolve_colors(
            ColorMode::Auto,
            &env_with(&[("NO_COLOR", "0")]),
            true
        ));
        assert!(!resolve_colors(
            ColorMode::Auto,
            &env_with(&[("TERM", "dumb")]),
            true
        ));

        // Auto honors CLICOLOR_FORCE (non-"0" forces even on non-TTY / TERM=dumb / NO_COLOR).
        let force_dumb = env_with(&[("CLICOLOR_FORCE", "1"), ("TERM", "dumb"), ("NO_COLOR", "1")]);
        assert!(resolve_colors(ColorMode::Auto, &force_dumb, false));
        assert!(!resolve_colors(
            ColorMode::Auto,
            &env_with(&[("CLICOLOR_FORCE", "0")]),
            false
        ));

        // Default context derives stderr_colors_enabled defensively from Auto + env + stderr TTY.
        assert_eq!(
            CliContext::default().stderr_colors_enabled(),
            resolve_colors(
                ColorMode::Auto,
                &OsEnv::default(),
                std::io::stderr().is_terminal(),
            )
        );
    }
}

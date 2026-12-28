// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Write as _;
use std::future::Future;
use std::io::{IsTerminal, Write as _};
use std::time::Duration;

use anyhow::Result;
use cling::Collect;
use crossterm::style::ResetColor;
use crossterm::terminal::{
    BeginSynchronizedUpdate, Clear, ClearType, EndSynchronizedUpdate, EnterAlternateScreen,
    LeaveAlternateScreen,
};
use crossterm::{cursor, execute, queue};

use super::output::Console;
use crate::ui::console::Icon;

#[derive(clap::Args, Clone, Collect, Debug)]
pub struct Watch {
    /// Watch mode: re-run the command and refresh its output until interrupted. Can't be
    /// combined with --json
    #[clap(short, global = true)]
    watch: bool,
    /// Refresh interval of watch mode (-w), in seconds
    #[clap(short = 'n', default_value = "1.0", value_parser = parse_interval)]
    interval: f32,
}

fn parse_interval(value: &str) -> Result<f32, String> {
    let secs: f32 = value.parse().map_err(|err| format!("{err}"))?;
    match Duration::try_from_secs_f32(secs) {
        Ok(interval) if !interval.is_zero() => Ok(secs),
        _ => Err("must be a positive number of seconds".to_owned()),
    }
}

impl Watch {
    /// Whether watch mode was asked for (`-w`).
    pub fn is_enabled(&self) -> bool {
        self.watch
    }

    /// How often watch mode refreshes (`-n`).
    pub fn interval(&self) -> Duration {
        Duration::from_secs_f32(self.interval.max(0.1))
    }

    pub async fn run<F, O>(&self, mut what: F) -> Result<()>
    where
        F: FnMut() -> O,
        O: Future<Output = Result<()>>,
    {
        if !self.watch {
            return what().await;
        }
        if crate::CliContext::get().json_output() {
            return Err(crate::exit::BadInput(
                "watch mode (-w) cannot be combined with --json; poll the command instead".into(),
            )
            .into());
        }

        self.run_with_terminal(std::io::stdout().is_terminal(), what)
            .await
    }

    async fn run_with_terminal<F, O>(&self, is_tty: bool, mut what: F) -> Result<()>
    where
        F: FnMut() -> O,
        O: Future<Output = Result<()>>,
    {
        let mut interval = tokio::time::interval(Duration::from_secs_f32(self.interval));

        if !is_tty {
            loop {
                interval.tick().await;
                what().await?;
            }
        }

        let mut guard = WatchTerminalGuard::install();
        guard.enter_alternate_screen()?;

        loop {
            interval.tick().await;
            what().await?;
            print_the_output(
                self.interval,
                &guard.buffered_stdout,
                &guard.buffered_stderr,
            )?;
        }
    }
}

struct WatchTerminalGuard {
    prev_stdout: Console,
    prev_stderr: Console,
    buffered_stdout: Console,
    buffered_stderr: Console,
    in_alternate_screen: bool,
}

impl WatchTerminalGuard {
    fn install() -> Self {
        let prev_stdout = crate::ui::output::stdout();
        let prev_stderr = crate::ui::output::stderr();
        let buffered_stdout = Console::in_memory();
        let buffered_stderr = Console::in_memory();
        crate::ui::output::set_stdout(buffered_stdout.clone());
        crate::ui::output::set_stderr(buffered_stderr.clone());
        Self {
            prev_stdout,
            prev_stderr,
            buffered_stdout,
            buffered_stderr,
            in_alternate_screen: false,
        }
    }

    fn enter_alternate_screen(&mut self) -> Result<()> {
        queue!(
            std::io::stdout(),
            cursor::Hide,
            EnterAlternateScreen,
            Clear(ClearType::All),
            ResetColor
        )?;
        self.in_alternate_screen = true;
        Ok(())
    }
}

impl Drop for WatchTerminalGuard {
    fn drop(&mut self) {
        crate::ui::output::set_stdout(self.prev_stdout.clone());
        crate::ui::output::set_stderr(self.prev_stderr.clone());
        if self.in_alternate_screen {
            let mut stdout = std::io::stdout();
            let _ = execute!(stdout, cursor::Show, LeaveAlternateScreen, ResetColor);
        }
        if let Some(buf) = self.buffered_stdout.take_buffer()
            && !buf.is_empty()
        {
            let _ = self.prev_stdout.write_str(&buf);
        }
        if let Some(buf) = self.buffered_stderr.take_buffer()
            && !buf.is_empty()
        {
            let _ = self.prev_stderr.write_str(&buf);
        }
    }
}

fn print_the_output(
    interval: f32,
    buffered_stdout: &Console,
    buffered_stderr: &Console,
) -> Result<()> {
    let (_, rows) = crossterm::terminal::size()?;
    let max_row = rows.saturating_sub(2);
    let mut lock = std::io::stdout().lock();
    queue!(lock, cursor::MoveTo(0, 0), BeginSynchronizedUpdate)?;
    let _ = queue!(lock, Clear(ClearType::CurrentLine));
    let _ = writeln!(lock, "{} Refreshing every {}s.", Icon("👀", ""), interval);

    let out_buf = buffered_stdout.take_buffer().unwrap_or_default();
    let err_buf = buffered_stderr.take_buffer().unwrap_or_default();
    for line in out_buf.lines().chain(err_buf.lines()) {
        let (_, cur_row) = crossterm::cursor::position()?;
        if cur_row >= max_row {
            // enough printing...
            writeln!(lock, "(output truncated to fit screen)")?;
            queue!(lock, Clear(ClearType::UntilNewLine))?;
            break;
        }
        let _ = writeln!(lock, "{line}");
        queue!(lock, Clear(ClearType::UntilNewLine))?;
    }

    queue!(
        lock,
        Clear(ClearType::FromCursorDown),
        EndSynchronizedUpdate
    )?;
    let _ = lock.flush();
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use anyhow::bail;

    use super::*;
    use crate::ui::output::{TEST_CONSOLE_LOCK, set_stderr, set_stdout, stderr, stdout};

    #[tokio::test]
    async fn non_tty_watch_streams_and_propagates_error_without_swallowing_stderr() {
        let _lock = TEST_CONSOLE_LOCK.lock().await;
        let mem_out = Console::in_memory();
        let mem_err = Console::in_memory();
        set_stdout(mem_out.clone());
        set_stderr(mem_err.clone());

        let watch = Watch {
            watch: true,
            interval: 0.01,
        };
        let calls = AtomicUsize::new(0);
        let err = watch
            .run_with_terminal(false, || {
                let n = calls.fetch_add(1, Ordering::Relaxed);
                async move {
                    writeln!(stdout(), "tick {n}").unwrap();
                    writeln!(stderr(), "meta {n}").unwrap();
                    if n == 1 {
                        bail!("boom");
                    }
                    Ok(())
                }
            })
            .await
            .unwrap_err();

        assert!(err.to_string().contains("boom"));
        writeln!(stderr(), "Error: {err}").unwrap();

        assert_eq!(mem_out.take_buffer().as_deref(), Some("tick 0\ntick 1\n"));
        assert_eq!(
            mem_err.take_buffer().as_deref(),
            Some("meta 0\nmeta 1\nError: boom\n")
        );

        set_stdout(Console::stdout());
        set_stderr(Console::stderr());
    }

    #[test]
    fn watch_terminal_guard_restores_consoles_and_flushes_buffers_on_drop() {
        let _lock = TEST_CONSOLE_LOCK.blocking_lock();
        let prev_out = Console::in_memory();
        let prev_err = Console::in_memory();
        set_stdout(prev_out.clone());
        set_stderr(prev_err.clone());

        {
            let _guard = WatchTerminalGuard::install();
            writeln!(stdout(), "buffered out").unwrap();
            writeln!(stderr(), "buffered err").unwrap();
            assert_eq!(prev_out.take_buffer().as_deref(), Some(""));
            assert_eq!(prev_err.take_buffer().as_deref(), Some(""));
        }

        // After guard drop (e.g. on command error), consoles are restored and buffers flushed.
        writeln!(stderr(), "Error: query failed").unwrap();
        assert_eq!(prev_out.take_buffer().as_deref(), Some("buffered out\n"));
        assert_eq!(
            prev_err.take_buffer().as_deref(),
            Some("buffered err\nError: query failed\n")
        );

        set_stdout(Console::stdout());
        set_stderr(Console::stderr());
    }
}

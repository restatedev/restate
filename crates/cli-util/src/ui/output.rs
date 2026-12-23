// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Write;
use std::sync::{Arc, Mutex, OnceLock};

use arc_swap::ArcSwap;

const BUF_INITIAL_CAPACITY: usize = 2048;

static GLOBAL_STDOUT_CONSOLE: OnceLock<ArcSwap<Console>> = OnceLock::new();
static GLOBAL_STDERR_CONSOLE: OnceLock<ArcSwap<Console>> = OnceLock::new();

fn stdout_slot() -> &'static ArcSwap<Console> {
    GLOBAL_STDOUT_CONSOLE.get_or_init(|| ArcSwap::from_pointee(Console::stdout()))
}

fn stderr_slot() -> &'static ArcSwap<Console> {
    GLOBAL_STDERR_CONSOLE.get_or_init(|| ArcSwap::from_pointee(Console::stderr()))
}

pub fn set_stdout(out: Console) {
    stdout_slot().store(Arc::new(out));
}

pub fn set_stderr(err: Console) {
    stderr_slot().store(Arc::new(err));
}

pub fn stdout() -> Console {
    stdout_slot().load().as_ref().clone()
}

pub fn stderr() -> Console {
    stderr_slot().load().as_ref().clone()
}

#[derive(Debug, Clone)]
pub struct Console {
    inner: Arc<BufferedOutput>,
}

#[derive(Debug)]
enum BufferedOutput {
    Stdout,
    Stderr,
    Memory(Mutex<String>),
}

impl Console {
    pub fn stdout() -> Self {
        Self {
            inner: Arc::new(BufferedOutput::Stdout),
        }
    }

    pub fn stderr() -> Self {
        Self {
            inner: Arc::new(BufferedOutput::Stderr),
        }
    }

    pub fn in_memory() -> Self {
        Self {
            inner: Arc::new(BufferedOutput::Memory(Mutex::new(String::with_capacity(
                BUF_INITIAL_CAPACITY,
            )))),
        }
    }

    pub fn take_buffer(&self) -> Option<String> {
        if let BufferedOutput::Memory(ref buffer) = *self.inner {
            Some(std::mem::take(&mut buffer.lock().unwrap()))
        } else {
            None
        }
    }
}

impl Write for Console {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        use std::io::Write;
        match *self.inner {
            BufferedOutput::Stdout => std::io::stdout()
                .write_all(s.as_bytes())
                .map_err(|_| std::fmt::Error),
            BufferedOutput::Stderr => std::io::stderr()
                .write_all(s.as_bytes())
                .map_err(|_| std::fmt::Error),
            BufferedOutput::Memory(ref buf) => {
                let mut guard = buf.lock().unwrap();
                write!(guard, "{s}")
            }
        }
    }
}

#[cfg(test)]
pub(crate) static TEST_CONSOLE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
mod tests {
    use std::fmt::Write;

    use super::*;

    #[test]
    fn set_stdout_and_set_stderr_can_be_restored() {
        let _guard = TEST_CONSOLE_LOCK.blocking_lock();
        let sentinel_out = Console::in_memory();
        let sentinel_err = Console::in_memory();
        set_stdout(sentinel_out.clone());
        set_stderr(sentinel_err.clone());

        let mem_out = Console::in_memory();
        let mem_err = Console::in_memory();
        set_stdout(mem_out.clone());
        set_stderr(mem_err.clone());

        writeln!(stdout(), "captured out").unwrap();
        writeln!(stderr(), "captured err").unwrap();

        set_stdout(sentinel_out.clone());
        set_stderr(sentinel_err.clone());

        assert_eq!(mem_out.take_buffer().as_deref(), Some("captured out\n"));
        assert_eq!(mem_err.take_buffer().as_deref(), Some("captured err\n"));

        writeln!(stdout(), "after restore").unwrap();
        writeln!(stderr(), "after restore err").unwrap();
        assert_eq!(mem_out.take_buffer().as_deref(), Some(""));
        assert_eq!(mem_err.take_buffer().as_deref(), Some(""));
        assert_eq!(
            sentinel_out.take_buffer().as_deref(),
            Some("after restore\n")
        );
        assert_eq!(
            sentinel_err.take_buffer().as_deref(),
            Some("after restore err\n")
        );

        set_stdout(Console::stdout());
        set_stderr(Console::stderr());
    }
}

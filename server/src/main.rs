// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error;
use std::io::IsTerminal;
use std::io::Write as _;
use std::ops::Div;
use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use codederror::CodedError;
use tracing::error;
use tracing::{info, trace, warn};

use restate_clock::ClockUpkeep;
use restate_core::TaskCenter;
use restate_core::TaskCenterBuilder;
use restate_core::TaskCenterFutureExt;
use restate_core::TaskKind;
use restate_errors::fmt::RestateCode;
use restate_rocksdb::RocksDbManager;
use restate_server::build_info;
use restate_tracing_instrumentation::TracingGuard;
use restate_tracing_instrumentation::init_tracing_and_logging;
use restate_tracing_instrumentation::prometheus_metrics::Prometheus;
use restate_types::art::render_restate_logo;
use restate_types::config::CommonOptionCliOverride;
use restate_types::config::{Configuration, PRODUCTION_PROFILE_DEFAULTS};
use restate_types::config_loader::ConfigLoaderBuilder;
use restate_types::net::listener::AddressBook;
use restate_types::nodes_config::Role;

mod signal;
mod telemetry;

use restate_node::Node;
#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

// On linux, run jemalloc with profiling enabled, but inactive (so there is no performance impact)
// If needed, profiling can be activated with :5122/debug/heap/activate, or by overriding this value with $MALLOC_CONF
#[cfg(target_os = "linux")]
#[unsafe(export_name = "malloc_conf")]
pub static MALLOC_CONF: &[u8] = b"prof:true,prof_active:false,lg_prof_sample:19\0";

#[derive(Debug, clap::Parser)]
#[command(author, version, about)]
struct RestateArguments {
    /// Set a configuration file to use for Restate.
    /// For more details, check the documentation.
    #[arg(
        short,
        long = "config-file",
        env = "RESTATE_CONFIG",
        value_name = "FILE"
    )]
    config_file: Option<PathBuf>,

    /// Dumps the loaded configuration (or default if no config-file is set) to stdout and exits.
    /// Defaults will include any values overridden by environment variables.
    #[clap(long)]
    dump_config: bool,

    /// Use default production configuration profile.
    #[clap(long)]
    production: bool,

    /// Do not print the restate logo on startup
    #[clap(long)]
    no_logo: bool,

    #[clap(flatten)]
    opts_overrides: CommonOptionCliOverride,

    #[clap(long)]
    /// Run in metadata migration mode. This limits the node roles so you
    /// can run one-off metadata migrations without starting workers/ingress/log servers.
    /// Required to run `restatectl metadata migrate`
    metadata_migration_mode: bool,
}

const EXIT_CODE_FAILURE: i32 = 1;

fn main() {
    // Start the global clock upkeep thread
    let Ok(_clock) = ClockUpkeep::start() else {
        eprintln!("Failed to start restate internal clock thread!");
        std::process::exit(EXIT_CODE_FAILURE);
    };
    // We need to install a crypto provider explicitly because we depend on crates that activate the
    // ring as well aws_lc_rs rustls features. Unfortunately, these features are not additive. See
    // https://github.com/rustls/rustls/issues/1877. We can remove this line of code once all our
    // dependencies activate only one of the features or once rustls allows both features to be
    // activated. Restate's post-quantum TLS policy is installed here, before any TLS config is built.
    restate_core::network::tls::install_default_crypto_provider();
    let cli_args = RestateArguments::parse();

    // We capture the absolute path of the config file on startup before we change the current
    // working directory (base-dir arg). Symlinks are kept unresolved so that a swapped target
    // (a Kubernetes ConfigMap update) is still found by the config watcher.
    let config_path = cli_args
        .config_file
        .as_ref()
        .map(|p| std::path::absolute(p).expect("config-file path is valid"));

    // Initial configuration loading
    let mut config_loader_builder = ConfigLoaderBuilder::default();

    if cli_args.production {
        config_loader_builder.custom_default((*PRODUCTION_PROFILE_DEFAULTS).clone());
    }

    let config_loader = config_loader_builder
        .load_env(true)
        .path(config_path)
        .cli_override(cli_args.opts_overrides.clone())
        .metadata_migration_mode(cli_args.metadata_migration_mode)
        .build()
        .unwrap();

    let config = match config_loader.load_once() {
        Ok(c) => c,
        Err(e) => {
            // We cannot use tracing here as it's not configured yet
            eprintln!("{}", e.decorate());
            eprintln!("{:#?}", RestateCode::from_code(e.code()));
            std::process::exit(EXIT_CODE_FAILURE);
        }
    };
    if cli_args.dump_config {
        println!("{}", config.dump().expect("config is toml serializable"));
        std::process::exit(0);
    }

    // Install the recorder as early as possible
    let mut prometheus = Prometheus::install(&config.common);

    // Setting initial configuration as global current
    restate_types::config::set_current_config(config);
    if rlimit::increase_nofile_limit(u64::MAX).is_err() {
        warn!("Failed to increase the number of open file descriptors limit.");
    }

    // create the parent data directory if it doesn't exist
    let data_dir = restate_types::config::node_filepath("");
    if !data_dir.exists()
        && let Err(err) = std::fs::create_dir_all(&data_dir)
    {
        // We cannot use tracing here as it's not configured yet
        eprintln!(
            "failed to create data directory at {}: {err}",
            data_dir.display()
        );
        std::process::exit(EXIT_CODE_FAILURE);
    }

    let tc = TaskCenterBuilder::default()
        .options(Configuration::pinned().common.clone())
        .build()
        .expect("task_center builds");
    let res = tc.block_on({
        async move {
            // The watchdog allows another grace period after the task center's own shutdown
            // timeout. This covers the tracing shutdown (half the grace period) and the RocksDB
            // flush that follow it.
            TaskCenter::enable_shutdown_watchdog();

            // Apply tracing config globally
            // We need to apply this first to log correctly
            let tracing_guard =
                init_tracing_and_logging(&Configuration::pinned().common)
                    .expect("failed to configure logging and tracing");

            let tls_crypto_provider = restate_core::network::tls::crypto_provider();
            info!(
                kx_groups = ?tls_crypto_provider
                    .kx_groups
                    .iter()
                    .map(|group| group.name())
                    .collect::<Vec<_>>(),
                cipher_suites = ?tls_crypto_provider
                    .cipher_suites
                    .iter()
                    .map(|suite| suite.suite())
                    .collect::<Vec<_>>(),
                "TLS crypto policy: TLS 1.3 and TLS 1.2 with post-quantum first key exchange"
            );

            let mut address_book = AddressBook::new(data_dir);

            if std::io::stdout().is_terminal() && !cli_args.no_logo {
                let mut stdout = std::io::stdout().lock();
                let _ = writeln!(
                    stdout,
                    "{}",
                    render_restate_logo(!Configuration::pinned().common.log_disable_ansi_codes)
                );
                let _ = writeln!(
                    &mut stdout,
                    "{:^40}",
                    format!("Restate {}", build_info::RESTATE_SERVER_VERSION)
                );
                let _ = writeln!(&mut stdout, "{:^40}", "https://restate.dev/");
                let _ = writeln!(&mut stdout);
            }

            if cli_args.metadata_migration_mode {
                warn!("Metadata migration mode enabled.");
                warn!("Only use this mode to move metadata from the current store to a new store with `restatectl metadata migrate`; invocation processing is disabled while it is active.");
            }

            // Attempts to bind on all configured ports as early as possible so we can detect
            // if we can't bind to certain ports or if we can't open unix sockets before we
            // do any serious work.
            if let Err(err) = address_book.bind_from_config(&Configuration::pinned()).await {
                eprintln!("Failed: {err}");
                handle_error(err);
            }

            print_address_book(&address_book, &Configuration::pinned());
            // spawn checking latest release
            let _ = TaskCenter::spawn_unmanaged(
                TaskKind::Background,
                "check-latest-release",
                build_info::check_if_latest_version(),
            );
            // Starts prometheus periodic upkeep tasks
            prometheus.start_upkeep_task();

            // Log panics as tracing errors if possible
            let prev_hook = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |panic_info| {
                let thread = std::thread::current();
                let thread_name = thread.name();
                // Make sure we also print on stderr in case tracing is borked!
                eprintln!("\n[{thread_name:?}]  PANIC!!!\n{panic_info}\n");
                tracing_panic::panic_hook(panic_info);
                // run original hook if any.
                prev_hook(panic_info);
            }));

            let config_source = if let Some(config_file) = cli_args.config_file {
                config_file.display().to_string()
            } else {
                "[default]".to_owned()
            };

            info!(
                node_name = Configuration::pinned().node_name(),
                config_source = %config_source,
                base_dir = %restate_types::config::node_filepath("").display(),
                cpus = % Configuration::num_cpus(),
                "Starting Restate Server {}",
                build_info::build_info()
            );

            // Initialize rocksdb manager
            let rocksdb_manager = RocksDbManager::init();

            // ensures we run rocksdb shutdown after the shutdown_node routine.
            TaskCenter::set_on_shutdown(Box::pin(async {
                rocksdb_manager.shutdown().await;
            }));

            // start config watcher
            config_loader.start();

            // Initialize telemetry
            let telemetry = telemetry::Telemetry::create(&Configuration::pinned());
            telemetry.start();

            let node = Node::create(Configuration::live(), prometheus, address_book).await;
            if let Err(err) = node {
                handle_error(err);
            }
            // We ignore errors since we will wait for shutdown below anyway.
            // This starts node roles and the rest of the system async under tasks managed by
            // the TaskCenter.
            let _ = TaskCenter::spawn(TaskKind::SystemBoot, "init", node.unwrap().start());

            let tc_cancel_token = TaskCenter::current().shutdown_token();
            let config_update_watcher = Configuration::watcher();
            tokio::pin!(config_update_watcher);
            let mut shutdown = false;
            loop {
                tokio::select! {
                    signal_name = signal::shutdown() => {
                        if shutdown {
                            // user is impatient, terminate immediately.
                            warn!("Received {signal_name} during an ongoing shutdown, exiting now!");
                            break;
                        }

                        shutdown = true;
                        tokio::spawn(
                            async move {
                                let signal_reason = format!("received signal {signal_name}");
                                TaskCenter::shutdown_node(&signal_reason, 0).await;
                            }.in_current_tc()
                        );
                    },
                    _ = config_update_watcher.changed(), if !shutdown => {
                        TaskCenter::with_current(|tc| tc.memory_controller().notify_config_update());
                        tracing_guard.on_config_update();
                    },
                    _ = signal::sighup_compact(), if !shutdown => {},
                    _ = signal::sigusr1_dump_config() => {},
                    _ = signal::sigusr2_tokio_dump() => {},
                    _ = tc_cancel_token.cancelled() => {
                        // Shutdown was requested by task center and it has completed.
                        break;
                    },
                };
            }

            shutdown_tracing(
                Configuration::pinned()
                    .common
                    .shutdown_grace_period()
                    .div(2),
                tracing_guard,
            )
            .await;
        }
    });

    let exit_code = tc.exit_code();
    // this is a no-op if rocksdb shutdown was completed already.
    RocksDbManager::get().on_ungraceful_shutdown();
    if let Err(err) = res {
        eprintln!("!!! Restate panicked during shutdown! {err:?}");
    }
    if exit_code != 0 {
        error!("Restate terminated with exit code {}!", exit_code);
    }
    // The process terminates with the task center requested exit code
    std::process::exit(exit_code);
}

fn print_address_book(address_book: &AddressBook, config: &Configuration) {
    if !std::io::stdout().is_terminal() {
        return;
    }

    let mut stdout = std::io::stdout().lock();
    if config.has_role(Role::Admin) {
        let address = config.admin.advertised_address(address_book);
        let _ = writeln!(&mut stdout, "Admin: {address}");
    }

    if config.has_role(Role::HttpIngress) {
        let address = config.ingress.advertised_address(address_book);
        let _ = writeln!(&mut stdout, "HTTP Ingress: {address}");
    }

    let address = config.common.advertised_address(address_book);
    let _ = writeln!(&mut stdout, "Message Fabric: {address}");
    let _ = writeln!(&mut stdout);
}

async fn shutdown_tracing(grace_period: Duration, tracing_guard: TracingGuard) {
    trace!("Shutting down tracing to flush pending spans");

    // Make sure that all pending spans are flushed
    let shutdown_tracing_with_timeout =
        tokio::time::timeout(grace_period, tracing_guard.async_shutdown());
    let shutdown_result = shutdown_tracing_with_timeout.await;

    if shutdown_result.is_err() {
        trace!("Failed to fully flush pending spans, terminating now.");
    }
}

fn handle_error<E: Error + CodedError>(err: E) -> ! {
    restate_errors::error_it!(err, "Restate application failed");
    // We terminate the main here in order to avoid the destruction of the Tokio
    // runtime. If we did this, potentially running Tokio tasks might otherwise cause panics
    // which adds noise.
    if let Some(db) = RocksDbManager::maybe_get() {
        db.on_ungraceful_shutdown();
    }
    std::process::exit(EXIT_CODE_FAILURE);
}

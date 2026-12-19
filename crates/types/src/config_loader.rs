// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::path::PathBuf;
use std::time::Duration;

use figment::Figment;
use figment::providers::{Env, Format, Serialized, Toml};
use notify::{EventKind, RecommendedWatcher, RecursiveMode};
use notify_debouncer_full::{
    DebounceEventResult, DebouncedEvent, Debouncer, RecommendedCache, new_debouncer,
};
use tracing::{debug, error, warn};

use crate::config::{Configuration, InvalidConfigurationError};
use crate::nodes_config::Role;

#[derive(thiserror::Error, codederror::CodedError, Debug)]
#[code(restate_errors::RT0002)]
pub enum ConfigLoadError {
    #[error("configuration loading error: {0}")]
    Figment(Box<figment::Error>),
    #[error("invalid configuration: {0}")]
    InvalidConfiguration(#[from] InvalidConfigurationError),
}

// Because thiserror doesn't support auto-boxing or auto implements From with boxing.
impl From<figment::Error> for ConfigLoadError {
    fn from(value: figment::Error) -> Self {
        Self::Figment(Box::new(value))
    }
}

#[derive(Debug, Default, derive_builder::Builder)]
#[builder(default)]
pub struct ConfigLoader {
    path: Option<PathBuf>,
    load_env: bool,
    #[builder(setter(strip_option))]
    custom_default: Option<Configuration>,
    #[cfg(feature = "clap")]
    #[builder(setter(strip_option))]
    cli_override: Option<crate::config::CommonOptionCliOverride>,
    disable_watch: bool,
    #[cfg(test)]
    disable_apply_cascading_values: bool,
    metadata_migration_mode: bool,
}

impl ConfigLoader {
    pub fn load_once(&self) -> Result<Configuration, ConfigLoadError> {
        let defaults = self.custom_default.clone().unwrap_or_default();

        let mut figment = Figment::from(Serialized::defaults(defaults));
        // Load configuration file
        if let Some(path) = &self.path {
            figment = figment.merge(Toml::file_exact(path.as_path()));
        }

        // Merge with environment variables
        if self.load_env {
            figment = Self::merge_with_env(figment);
        }

        #[cfg(feature = "clap")]
        // Merge with CLI overrides
        if let Some(cli_overrides) = self.cli_override.clone() {
            figment = figment.merge(Figment::from(Serialized::defaults(cli_overrides)))
        }

        let mut config: Configuration = figment.extract()?;

        // network base options need to be propagated downstream
        config.common.set_derived_values(&config.networking)?;
        config.admin.set_derived_values(&config.common);
        config
            .ingress
            .set_derived_values(&config.common, &config.networking);
        config
            .worker
            .set_derived_values(&config.common, &config.networking);

        if self.metadata_migration_mode {
            // In metadata migration mode we keep only Admin and MetadataServer roles that were
            // configured, dropping everything else.
            config.common.roles = config
                .common
                .roles
                .into_iter()
                .filter(|role| role == &Role::Admin || role == &Role::MetadataServer)
                .collect();
        }

        #[cfg(test)]
        let config = if !self.disable_apply_cascading_values {
            config.apply_cascading_values()
        } else {
            config
        };

        #[cfg(not(test))]
        let config = config.apply_cascading_values();

        config.validate()?;

        Ok(config)
    }

    fn merge_with_env(figment: Figment) -> Figment {
        let fig = figment
            .merge(
                Env::prefixed("RESTATE_")
                    .split("__")
                    .map(|k| k.as_str().replace('_', "-").into()),
            )
            // Override tracing.log with RUST_LOG, if present
            .merge(Env::raw().only(&["RUST_LOG"]).map(|_| "log-filter".into()))
            .merge(
                Env::raw()
                    .only(&["HTTP_PROXY"])
                    .map(|_| "worker.invoker.http-proxy".into()),
            )
            .merge(
                Env::raw()
                    .only(&["NO_PROXY"])
                    .map(|_| "worker.invoker.no-proxy".into()),
            )
            .merge(
                Env::raw()
                    .only(&["AWS_EXTERNAL_ID"])
                    .map(|_| "worker.invoker.aws-assume-role-external-id".into()),
            )
            .merge(
                Env::raw()
                    .only(&["MEMORY_LIMIT"])
                    .map(|_| "rocksdb-total-memory-size".into()),
            );

        match Env::var("DO_NOT_TRACK").as_deref() {
            Some("yes" | "1" | "true") => fig.join(("disable-telemetry", true)),
            Some("no" | "0" | "false") => fig.join(("disable-telemetry", false)),
            _ => fig,
        }
    }

    pub fn start(self) {
        if self.disable_watch || self.path.is_none() {
            return;
        }

        let path = self.path.clone().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        // Automatically select the best implementation for watching files on
        // the current platform.
        let Ok(mut debouncer) = new_debouncer(
            Duration::from_secs(3),
            None,
            move |res: DebounceEventResult| match res {
                Ok(events) => tx.send(events).unwrap(),
                Err(e) => warn!("Error {:?}", e),
            },
        ) else {
            warn!(
                "Couldn't initialize configuration watcher, config changes will not be monitored",
            );
            return;
        };

        debug!("Installing watcher for config changes: {}", path.display());
        if let Err(e) = debouncer.watch(&path, notify::RecursiveMode::NonRecursive) {
            warn!("Couldn't install configuration watcher: {}", e);
            return;
        };

        std::thread::Builder::new()
            .name("config-watcher".to_owned())
            .spawn(move || {
                // It's important that we capture the watcher in the thread,
                // otherwise it'll be dropped and we won't be watching anything!
                debug!("Configuration watcher thread has started");
                let mut should_run = true;
                while should_run {
                    match rx.recv() {
                        Ok(evs) => {
                            self.handle_events(&mut debouncer, evs);
                        }
                        Err(e) => {
                            error!("Cannot continue watching configuration changes: '{}!", e);
                            should_run = false;
                        }
                    }
                }
                debug!("Config watcher thread has terminated");
            })
            .expect("start config watcher thread");
    }

    fn handle_events(
        &self,
        debouncer: &mut Debouncer<RecommendedWatcher, RecommendedCache>,
        events: Vec<DebouncedEvent>,
    ) {
        let mut should_update = false;
        for event in events {
            match event.kind {
                EventKind::Modify(_) => {
                    if let Some(path) = event.paths.first() {
                        warn!("Detected configuration file changes: {:?}", path.display());
                    } else {
                        warn!("Detected configuration file changes");
                    }

                    should_update = true;
                }
                EventKind::Remove(_) => {
                    // some editors (looking at you vim) replace the entire file on save, and
                    // Kubernetes updates a mounted ConfigMap by swapping a symlinked directory.
                    // Both remove the watched inode, so the watch stops and we need to re-watch
                    // the configured path. The event carries the resolved path, which may no
                    // longer exist, so the configured path (and not the event's) is re-watched.
                    should_update = true;
                    for path in &event.event.paths {
                        warn!("Detected configuration file changes: {:?}", path.display());
                        _ = debouncer.unwatch(path);
                    }
                    if let Some(path) = &self.path
                        && let Err(err) = debouncer.watch(path, RecursiveMode::NonRecursive)
                    {
                        warn!(error = %err, "Failed to re-watch {}", path.display());
                    }
                }
                _ => continue,
            }
        }

        if should_update {
            match self.load_once() {
                Ok(config) => {
                    crate::config::set_current_config(config);
                }
                Err(e) => {
                    warn!(
                        "Error updating configuration, config was not updated: {}",
                        e
                    );
                }
            }
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::fs;
    use std::path::Path;
    use std::time::{Duration, Instant};

    use super::*;

    // Kubernetes updates a mounted ConfigMap by writing a new timestamped directory, swapping
    // the `..data` symlink to it, and removing the old directory; `config.toml` itself is a
    // symlink through `..data`. Install one version that way.
    fn install(dir: &Path, version: &str) {
        let versioned = dir.join(format!("..{version}"));
        fs::create_dir(&versioned).unwrap();
        fs::write(
            versioned.join("config.toml"),
            format!("cluster-name = \"{version}\"\n"),
        )
        .unwrap();
        let tmp = dir.join("..data_tmp");
        std::os::unix::fs::symlink(&versioned, &tmp).unwrap();
        let data = dir.join("..data");
        let previous = fs::read_link(&data).ok();
        fs::rename(tmp, &data).unwrap();
        if let Some(previous) = previous {
            fs::remove_dir_all(previous).unwrap();
        }
    }

    fn wait_for_cluster_name(expected: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while Configuration::pinned().common.cluster_name() != expected {
            assert!(
                Instant::now() < deadline,
                "configuration was not reloaded to cluster-name {expected}"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    #[test_log::test]
    fn reloads_across_symlink_swaps() {
        let dir = restate_test_util::tempdir().unwrap();
        install(dir.path(), "v1");
        let path = dir.path().join("config.toml");
        std::os::unix::fs::symlink("..data/config.toml", &path).unwrap();

        let loader = ConfigLoaderBuilder::default()
            .path(Some(path))
            .build()
            .unwrap();
        crate::config::set_current_config(loader.load_once().unwrap());
        assert_eq!(Configuration::pinned().common.cluster_name(), "v1");
        loader.start();

        // the watched inode disappears with every swap; the loader has to keep up twice
        install(dir.path(), "v2");
        wait_for_cluster_name("v2");
        install(dir.path(), "v3");
        wait_for_cluster_name("v3");
    }
}

#[cfg(test)]
mod env_override_tests {
    use super::*;

    // The proxy and AWS profile env vars are the documented way to override the service client
    // options, which are only read from `worker.invoker` now. nextest runs each test in its own
    // process, so mutating the environment here cannot affect other tests.
    #[test]
    fn proxy_and_aws_env_vars_land_on_worker_invoker() {
        unsafe {
            std::env::set_var("HTTP_PROXY", "http://proxy:3128");
            std::env::set_var("NO_PROXY", "localhost");
            std::env::set_var("AWS_EXTERNAL_ID", "external-id");
        }

        let config = ConfigLoaderBuilder::default()
            .load_env(true)
            .build()
            .unwrap()
            .load_once()
            .unwrap();

        let service_client = &config.worker.invoker.service_client;
        assert_eq!(
            service_client.http.http_proxy.as_deref(),
            Some("http://proxy:3128")
        );
        assert!(matches!(
            service_client.http.no_proxy,
            Some(crate::config::NoProxy::CommaSeparated(ref v)) if v == "localhost"
        ));
        assert_eq!(
            service_client.lambda.aws_assume_role_external_id.as_deref(),
            Some("external-id")
        );
    }
}

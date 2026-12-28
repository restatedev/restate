// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use figment::providers::{Env, Format, Serialized, Toml};
use figment::value::Dict;
use figment::{Figment, Metadata, Profile, Provider};
use notify::{EventKind, RecommendedWatcher, RecursiveMode};
use notify_debouncer_full::{
    DebounceEventResult, DebouncedEvent, Debouncer, RecommendedCache, new_debouncer,
};
use parking_lot::Mutex;
use tracing::{debug, error, info, warn};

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

/// Runtime configuration overrides: dotted configuration keys (e.g.
/// `worker.invoker.inactivity-timeout`) mapped to raw values, parsed like the values of
/// `RESTATE_*` environment variables.
pub type RuntimeOverrides = BTreeMap<String, String>;

#[derive(thiserror::Error, Debug)]
pub enum RuntimeOverrideError {
    #[error(
        "invalid configuration key '{0}': expected dot-separated names, e.g. \
         'worker.invoker.inactivity-timeout'"
    )]
    InvalidKey(String),
    #[error(transparent)]
    Load(#[from] ConfigLoadError),
}

/// Handle to the runtime configuration overrides of a started [`ConfigLoader`]. Overrides form
/// the topmost configuration layer, on top of defaults, the configuration file, environment
/// variables and CLI options. They are kept in memory only and are lost when the process
/// restarts.
#[derive(Clone)]
pub struct RuntimeOverridesHandle(Arc<ConfigLoader>);

impl RuntimeOverridesHandle {
    /// Returns the currently active runtime configuration overrides.
    pub fn get(&self) -> RuntimeOverrides {
        self.0.runtime_overrides.lock().clone()
    }

    /// Removes the `unset` overrides, then adds the `set` ones. Removing a key also removes the
    /// overrides nested under it, e.g. removing `worker.invoker` removes
    /// `worker.invoker.inactivity-timeout`. The resulting configuration is validated before it
    /// is applied; on failure, neither the overrides nor the live configuration change. Returns
    /// the overrides after the update.
    pub fn update(
        &self,
        unset: Vec<String>,
        set: RuntimeOverrides,
    ) -> Result<RuntimeOverrides, RuntimeOverrideError> {
        if let Some(key) = unset
            .iter()
            .chain(set.keys())
            .find(|key| key.split('.').any(str::is_empty))
        {
            return Err(RuntimeOverrideError::InvalidKey(key.clone()));
        }
        self.apply(|overrides| {
            for key in unset {
                let nested_prefix = format!("{key}.");
                overrides.retain(|k, _| *k != key && !k.starts_with(&nested_prefix));
            }
            overrides.extend(set);
        })
    }

    /// Removes all runtime overrides, reverting to the configuration of the lower layers.
    pub fn clear(&self) -> Result<(), RuntimeOverrideError> {
        self.apply(BTreeMap::clear).map(|_| ())
    }

    fn apply(
        &self,
        f: impl FnOnce(&mut RuntimeOverrides),
    ) -> Result<RuntimeOverrides, RuntimeOverrideError> {
        // Holding the lock while loading and installing the configuration serializes us with
        // the file watcher, so that neither can install a configuration built from stale layers.
        let mut overrides = self.0.runtime_overrides.lock();
        let mut candidate = overrides.clone();
        f(&mut candidate);
        let config = self.0.load_with_overrides(&candidate)?;
        // Only the keys: values may hold secrets
        info!(
            "Applying runtime configuration overrides: {:?}",
            candidate.keys().collect::<Vec<_>>()
        );
        *overrides = candidate;
        crate::config::set_current_config(config);
        Ok(overrides.clone())
    }
}

/// Figment provider of the runtime overrides, named so that errors point at them.
struct RuntimeOverridesProvider<'a>(&'a RuntimeOverrides);

impl Provider for RuntimeOverridesProvider<'_> {
    fn metadata(&self) -> Metadata {
        Metadata::named("runtime configuration overrides")
    }

    fn data(&self) -> Result<figment::value::Map<Profile, Dict>, figment::Error> {
        let mut dict = Dict::new();
        for (key, value) in self.0 {
            // Parse values the way figment parses environment variables
            insert_nested(&mut dict, key, value.parse().expect("infallible"));
        }
        Ok(Profile::Default.collect(dict))
    }
}

/// Inserts `value` at the location of the dotted `key`, creating the intermediate tables.
fn insert_nested(dict: &mut Dict, key: &str, value: figment::value::Value) {
    use figment::value::{Tag, Value};

    let Some((head, rest)) = key.split_once('.') else {
        dict.insert(key.to_owned(), value);
        return;
    };
    let entry = dict
        .entry(head.to_owned())
        .or_insert_with(|| Value::Dict(Tag::Default, Dict::new()));
    if !matches!(entry, Value::Dict(..)) {
        *entry = Value::Dict(Tag::Default, Dict::new());
    }
    let Value::Dict(_, nested) = entry else {
        unreachable!("entry is a table");
    };
    insert_nested(nested, rest, value);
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
    #[builder(setter(skip))]
    runtime_overrides: Mutex<RuntimeOverrides>,
}

impl ConfigLoader {
    pub fn load_once(&self) -> Result<Configuration, ConfigLoadError> {
        self.load_with_overrides(&self.runtime_overrides.lock())
    }

    fn load_with_overrides(
        &self,
        runtime_overrides: &RuntimeOverrides,
    ) -> Result<Configuration, ConfigLoadError> {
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

        if !runtime_overrides.is_empty() {
            figment = figment.merge(RuntimeOverridesProvider(runtime_overrides));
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
                    .map(|_| "http-proxy".into()),
            )
            .merge(Env::raw().only(&["NO_PROXY"]).map(|_| "no-proxy".into()))
            .merge(
                Env::raw()
                    .only(&["AWS_EXTERNAL_ID"])
                    .map(|_| "aws-assume-role-external-id".into()),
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

    /// Starts watching the configuration file for changes, unless disabled, and returns the
    /// handle through which runtime overrides are applied.
    pub fn start(self) -> RuntimeOverridesHandle {
        let this = Arc::new(self);
        if !this.disable_watch
            && let Some(path) = this.path.clone()
        {
            Self::watch(Arc::clone(&this), path);
        }
        RuntimeOverridesHandle(this)
    }

    fn watch(this: Arc<Self>, path: PathBuf) {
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
                            this.handle_events(&mut debouncer, evs);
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
            // Hold the lock until the configuration is installed, see `RuntimeOverridesHandle::apply`
            let overrides = self.runtime_overrides.lock();
            match self.load_with_overrides(&overrides) {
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
mod runtime_overrides_tests {
    use std::time::Duration;

    use super::*;

    fn overrides<const N: usize>(entries: [(&str, &str); N]) -> RuntimeOverrides {
        entries
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect()
    }

    #[test]
    fn runtime_overrides_layer() {
        let loader = ConfigLoaderBuilder::default().build().unwrap();

        // Values are parsed like environment variables: numbers, booleans and strings
        let config = loader
            .load_with_overrides(&overrides([
                ("default-num-partitions", "4"),
                ("auto-provision", "false"),
                ("worker.invoker.inactivity-timeout", "7m"),
                ("worker.invoker.abort-timeout", "1m"),
            ]))
            .unwrap();
        assert_eq!(config.common.default_num_partitions, 4);
        assert!(!config.common.auto_provision);
        assert_eq!(
            config.worker.invoker.inactivity_timeout.to_std(),
            Duration::from_secs(7 * 60)
        );
        assert_eq!(
            config.worker.invoker.abort_timeout.to_std(),
            Duration::from_secs(60)
        );

        let err = loader
            .load_with_overrides(&overrides([("worker.invoker.abort-timeout", "soon")]))
            .unwrap_err();
        assert!(
            err.to_string().contains("runtime configuration overrides"),
            "{err}"
        );
    }

    #[test]
    fn runtime_overrides_handle() {
        let loader = ConfigLoaderBuilder::default().build().unwrap();
        let baseline = loader.load_once().unwrap();
        let handle = loader.start();
        let timeout = || {
            crate::config::Configuration::pinned()
                .worker
                .invoker
                .inactivity_timeout
                .to_std()
        };
        let num_partitions = || {
            crate::config::Configuration::pinned()
                .common
                .default_num_partitions
        };

        let applied = handle
            .update(
                Vec::new(),
                overrides([
                    ("worker.invoker.inactivity-timeout", "7m"),
                    ("worker.invoker.abort-timeout", "1m"),
                ]),
            )
            .unwrap();
        assert_eq!(applied.len(), 2);
        assert_eq!(timeout(), Duration::from_secs(7 * 60));

        // Invalid keys and values are rejected without touching the active overrides
        assert!(matches!(
            handle.update(vec!["worker..invoker".to_owned()], RuntimeOverrides::new()),
            Err(RuntimeOverrideError::InvalidKey(_))
        ));
        assert!(matches!(
            handle.update(
                Vec::new(),
                overrides([("worker.invoker.abort-timeout", "soon")])
            ),
            Err(RuntimeOverrideError::Load(_))
        ));
        assert_eq!(handle.get(), applied);
        assert_eq!(timeout(), Duration::from_secs(7 * 60));

        // Removing a key removes the overrides nested under it
        handle
            .update(vec!["worker.invoker".to_owned()], RuntimeOverrides::new())
            .unwrap();
        assert!(handle.get().is_empty());
        assert_eq!(
            timeout(),
            baseline.worker.invoker.inactivity_timeout.to_std()
        );

        handle
            .update(Vec::new(), overrides([("default-num-partitions", "4")]))
            .unwrap();
        assert_eq!(num_partitions(), 4);
        handle.clear().unwrap();
        assert!(handle.get().is_empty());
        assert_eq!(num_partitions(), baseline.common.default_num_partitions);
    }
}

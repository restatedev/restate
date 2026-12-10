// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Resolves restate's CLI default data/config directory paths

use std::fmt::Display;
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow};
use figment::providers::{Format, Serialized, Toml};
use figment::{Figment, Profile};
use serde::{Deserialize, Serialize};
use toml_edit::{DocumentMut, table, value};

use restate_cli_util::OsEnv;
use restate_types::net::address::{AdminPort, AdvertisedAddress, HttpIngressPort};

use crate::app::GlobalOpts;
use crate::commands::cloud::{CloudConfig, Credentials};
use crate::commands::profile::sections::is_reserved;

pub const CONFIG_FILENAME: &str = "config.toml";

/// Where the current profile was saved before it moved to `[global] profile` of the config
/// file. Still read when that key is absent; the next write moves its profile into the key.
pub const LEGACY_PROFILE_FILENAME: &str = "environment";
/// The key of the config file's `[global]` section naming the current profile.
pub const PROFILE_KEY: &str = "profile";
pub const PROFILE_ENV: &str = "RESTATE_PROFILE";
/// The former name of `$RESTATE_PROFILE`, still honoured.
pub const LEGACY_PROFILE_ENV: &str = "RESTATE_ENVIRONMENT";

pub const RESTATE_HOST_ENV: &str = "RESTATE_HOST";
pub const RESTATE_HOST_SCHEME_ENV: &str = "RESTATE_HOST_SCHEME";
pub const RESTATE_HOST_SCHEME_DEFAULT: &str = "http";

/// Environment variable to override the default config dir path
pub const CLI_CONFIG_HOME_ENV: &str = "RESTATE_CLI_CONFIG_HOME";
// This is CONFIG and not CONFIG_FILE to be consistent with RESTATE_CONFIG (server)
pub const CLI_CONFIG_FILE_ENV: &str = "RESTATE_CLI_CONFIG";

pub const RESTATE_AUTH_TOKEN_ENV: &str = "RESTATE_AUTH_TOKEN";
// TODO: Deprecated, will be removed once this is provided by the admin server
pub const INGRESS_URL_ENV: &str = "RESTATE_INGRESS_URL";
pub const ADMIN_URL_ENV: &str = "RESTATE_ADMIN_URL";
pub const EDITOR_ENV: &str = "RESTATE_EDITOR";

#[derive(Default, Clone, Serialize, Deserialize)]
pub struct CliConfig {
    pub environment_type: EnvironmentType,

    pub ingress_base_url: Option<AdvertisedAddress<HttpIngressPort>>,
    pub admin_base_url: Option<AdvertisedAddress<AdminPort>>,
    pub bearer_token: Option<String>,

    pub cloud: CloudConfig,
}

pub const LOCAL_PROFILE: Profile = Profile::const_new("local");

impl CliConfig {
    pub fn local() -> Self {
        Self {
            environment_type: EnvironmentType::Default,

            ingress_base_url: Some(AdvertisedAddress::default()),
            admin_base_url: Some(AdvertisedAddress::default()),
            bearer_token: None,

            cloud: CloudConfig::default(),
        }
    }
}

#[derive(Default, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EnvironmentType {
    #[default]
    Default,
    Cloud,
}

#[derive(Clone)]
pub struct CliEnv {
    pub config_home: PathBuf,
    pub config_file: PathBuf,
    legacy_profile_file: PathBuf,

    /// Default text editor for state editing
    pub editor: Option<String>,

    /// Current profile
    pub profile: Profile,
    pub profile_source: ProfileSource,
    /// The profile's settings
    pub config: CliConfig,
    /// What picking the profile ignored (variables shadowed by `-p`, a profile shadowed by
    /// the variables, a saved profile that no longer exists), for the user to see.
    pub warnings: Vec<String>,
}

#[derive(Clone)]
pub enum ProfileSource {
    /// `-p/--profile`
    Argument,
    /// `$RESTATE_ADMIN_URL`, `$RESTATE_INGRESS_URL`, `$RESTATE_AUTH_TOKEN` or `$RESTATE_HOST`:
    /// a server of their own, the config file isn't consulted.
    Variables,
    /// `$RESTATE_PROFILE`, or its former name `$RESTATE_ENVIRONMENT`
    EnvVar(&'static str),
    /// `[global] profile` of the config file (`restate profile use`)
    File,
    /// Nothing selected: `local`.
    None,
}

/// The name of the profile made of the `RESTATE_*` variables. The `__` prefix is reserved
/// (see `is_reserved`), so no profile of the config file can take it.
pub const VARIABLES_PROFILE: Profile = Profile::const_new("__env_vars__");

/// The variables that make a profile of their own (see [`adhoc_config`]).
const ADHOC_VARS: [&str; 4] = [
    ADMIN_URL_ENV,
    INGRESS_URL_ENV,
    RESTATE_AUTH_TOKEN_ENV,
    RESTATE_HOST_ENV,
];

impl Display for ProfileSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Argument => write!(f, "argument"),
            Self::Variables => write!(f, "environment variables"),
            Self::EnvVar(var) => write!(f, "${var}"),
            Self::File => write!(f, "config file"),
            Self::None => write!(f, "default"),
        }
    }
}

impl CliEnv {
    /// Uses GlobalOpts to override some options and to set others that are
    /// not accessible through the config/env.
    pub fn load(global_opts: &GlobalOpts) -> Result<Self> {
        let os_env = OsEnv::default();
        Self::load_from_env(&os_env, global_opts)
    }

    /// Loading CliEnv with a custom OsEnv. OsEnv can be customised in cfg(test)
    pub fn load_from_env(os_env: &OsEnv, global_opts: &GlobalOpts) -> Result<Self> {
        let config_home = os_env
            .get(CLI_CONFIG_HOME_ENV)
            .map(|x| Ok(PathBuf::from(x)))
            .unwrap_or_else(default_config_home)?;

        let config_file = os_env
            .get(CLI_CONFIG_FILE_ENV)
            .map(PathBuf::from)
            .unwrap_or_else(|| config_home.join(CONFIG_FILENAME));

        let legacy_profile_file = config_home.join(LEGACY_PROFILE_FILENAME);

        let default_editor = os_env
            .get(EDITOR_ENV)
            .or_else(|| os_env.get("VISUAL"))
            .or_else(|| os_env.get("EDITOR"));

        // The chain: the first level present wins outright, nothing layers. What it shadows
        // is reported in `warnings`, not dropped silently.
        let adhoc_vars = || {
            ADHOC_VARS
                .iter()
                .filter(|var| os_env.get(var).is_some())
                .map(|var| format!("${var}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let profile_var = [PROFILE_ENV, LEGACY_PROFILE_ENV]
            .into_iter()
            .find_map(|var| os_env.get(var).map(|profile| (var, profile)));
        let local = || {
            Ok::<_, anyhow::Error>(
                Self::profile_config(&config_file, &LOCAL_PROFILE)?
                    .unwrap_or_else(CliConfig::local),
            )
        };
        let mut warnings = vec![];
        let (profile, profile_source, config) = if let Some(profile) = &global_opts.profile {
            // 1. command line argument
            let config = Self::profile_config(&config_file, profile)?
                .ok_or_else(|| missing_profile(&config_file, profile, "-p/--profile"))?;
            // The variables aren't used, so they aren't parsed either: only named.
            let ignored = adhoc_vars();
            if !ignored.is_empty() {
                warnings.push(format!(
                    "Ignoring {ignored}: -p/--profile selects profile \"{profile}\""
                ));
            }
            (profile.clone(), ProfileSource::Argument, config)
        } else if let Some(config) = adhoc_config(os_env)? {
            // 2. the RESTATE_* variables, a server of their own
            // Not for `local`: the variables stand in for it.
            let shadowed = match &profile_var {
                Some((var, name)) => Some((name.clone(), format!("profile \"{name}\" of ${var}"))),
                None => saved_profile(&config_file, &legacy_profile_file)?
                    .map(|name| (name.clone(), format!("the current profile \"{name}\""))),
            };
            if let Some((_, shadowed)) = shadowed.filter(|(name, _)| LOCAL_PROFILE != name.as_str())
            {
                warnings.push(format!(
                    "Ignoring {shadowed}: using the server described by {}",
                    adhoc_vars()
                ));
            }
            (VARIABLES_PROFILE, ProfileSource::Variables, config)
        } else if let Some((var, name)) = profile_var {
            // 3. $RESTATE_PROFILE (or its former name)
            let profile = Profile::new(&name);
            let config = Self::profile_config(&config_file, &profile)?
                .ok_or_else(|| missing_profile(&config_file, &profile, &format!("${var}")))?;
            (profile, ProfileSource::EnvVar(var), config)
        } else if let Some(name) = saved_profile(&config_file, &legacy_profile_file)? {
            // 4. the config file (`restate profile use`); a profile removed since falls back
            // to `local`, so that `restate profile use` still runs to pick another
            let profile = Profile::new(&name);
            match Self::profile_config(&config_file, &profile)? {
                Some(config) => (profile, ProfileSource::File, config),
                None => {
                    warnings.push(format!(
                        "The current profile \"{name}\" doesn't exist; using \"local\" instead. \
                         Pick another with `restate profile use`"
                    ));
                    (LOCAL_PROFILE, ProfileSource::None, local()?)
                }
            }
        } else {
            // 5. default to 'local'
            (LOCAL_PROFILE, ProfileSource::None, local()?)
        };

        Ok(Self {
            config_home,
            config_file,
            legacy_profile_file,
            editor: default_editor,
            profile,
            profile_source,
            config,
            warnings,
        })
    }

    /// The settings of profile `profile` of the config file (`local` is built in), `None`
    /// when the config file doesn't define it.
    pub fn profile_config(config_file: &Path, profile: &Profile) -> Result<Option<CliConfig>> {
        let figment = profiles_figment(config_file);
        let defined = defined_profiles(&figment).any(|p| p == profile);
        let config = figment.select(profile.clone()).extract()?;
        Ok(defined.then_some(config))
    }

    /// Opens `path` in the user's editor. In non-interactive mode it fails instead,
    /// suggesting `alternative` (e.g. the matching `patch` command).
    pub fn open_default_editor(&self, path: &Path, alternative: &str) -> anyhow::Result<()> {
        if !restate_cli_util::CliContext::get().is_interactive() {
            return Err(crate::error::RestateCliError::bad_input(format!(
                "cannot open an editor in non-interactive mode; {alternative}"
            ))
            .into());
        }

        // if nothing else is defined, we use vim.
        let editor = self.editor.as_deref().unwrap_or("vi").to_owned();

        let mut child = std::process::Command::new(editor.clone())
            .arg(path)
            .spawn()
            .with_context(|| {
                format!(
                    "could not start the editor '{editor}'; set the {EDITOR_ENV}, VISUAL or \
                     EDITOR env variable to the editor to use, e.g. EDITOR=nano"
                )
            })?;

        let status = child.wait()?;

        if status.success() {
            Ok(())
        } else {
            Err(anyhow!(
                "editor {editor} exited with a non-successful exit code {:?}, \
                if you would like to use a specific editor, please either use: \
                (1) $VISUAL env variable \
                (2) EDITOR env variable or \
                (3) set the {EDITOR_ENV} env variable to a default editor.  ",
                status.code()
            ))
        }
    }

    pub fn ingress_base_url(&self) -> Result<&AdvertisedAddress<HttpIngressPort>> {
        match self.config.ingress_base_url.as_ref() {
            Some(ingress_base_url) => Ok(ingress_base_url),
            None => Err(anyhow!(
                "No Restate ingress endpoint has been configured for profile '{}'; set ${INGRESS_URL_ENV}, or add it with `restate profile add`",
                self.profile.as_str()
            )),
        }
    }

    pub fn admin_base_url(&self) -> Result<&AdvertisedAddress<AdminPort>> {
        match self.config.admin_base_url.as_ref() {
            Some(admin_base_url) => Ok(admin_base_url),
            None => Err(anyhow!(
                "No Restate admin endpoint has been configured for profile '{}'; set ${ADMIN_URL_ENV}, or add it with `restate profile add`",
                self.profile.as_str()
            )),
        }
    }

    pub async fn bearer_token(&self) -> Result<Option<String>> {
        match self.config.environment_type {
            EnvironmentType::Default => Ok(self.config.bearer_token.clone()),
            EnvironmentType::Cloud => {
                // a bearer token in the profile wins over the Cloud credentials
                if let Some(bearer_token) = &self.config.bearer_token {
                    return Ok(Some(bearer_token.clone()));
                }
                Ok(Some(self.cloud_access_token().await?))
            }
        }
    }

    fn cloud_user_credentials(&self) -> Result<(&str, String, &Credentials)> {
        use crate::error::{ErrorKind, RestateCliError};

        let cloud = &self.config.cloud;
        let user_id = cloud
            .environment_info
            .as_ref()
            .and_then(|info| info.user_id.as_deref());
        let Some(user_id) = user_id else {
            return Err(RestateCliError::new(
                ErrorKind::Auth,
                format!(
                    "Profile \"{}\" was written by an older CLI; log in again to import your Cloud environments",
                    self.profile
                ),
            )
            .with_unformatted_next_step("restate cloud login", "log in to Restate Cloud")
            .into());
        };
        let Some(user) = cloud.users.get(user_id) else {
            return Err(RestateCliError::new(
                ErrorKind::Auth,
                format!("No Restate Cloud credentials for user {user_id}"),
            )
            .with_unformatted_next_step("restate cloud login", "log in as them")
            .into());
        };
        let who = user.email.clone().unwrap_or_else(|| user_id.to_owned());
        Ok((user_id, who, &user.credentials))
    }

    /// The Restate Cloud credentials of the profile's user, and who that is (email, else
    /// user id): valid or not. A Cloud profile without a user was written by an older CLI
    /// and needs a login first.
    pub fn cloud_credentials(&self) -> Result<(String, &Credentials)> {
        let (_, who, credentials) = self.cloud_user_credentials()?;
        Ok((who, credentials))
    }

    /// A valid Restate Cloud access token for the profile's user, refreshing it with WorkOS
    /// if a refresh token is stored and the access token is near expiry or expired.
    pub async fn cloud_access_token(&self) -> Result<String> {
        let (user_id, who, credentials) = self.cloud_user_credentials()?;
        crate::commands::cloud::refresh::resolve_cloud_access_token(
            &self.config_file,
            user_id,
            &who,
            credentials,
            &self.config.cloud,
        )
        .await
    }

    /// The config file as a TOML document, as it is on disk; empty when there is none yet.
    pub fn read_config_document(&self) -> Result<DocumentMut> {
        let config_data = if self.config_file.is_file() {
            std::fs::read_to_string(self.config_file.as_path())
                .with_context(|| format!("Failed to read {}", self.config_file.display()))?
        } else {
            String::new()
        };
        config_data
            .parse::<DocumentMut>()
            .with_context(|| format!("Failed to parse {} as TOML", self.config_file.display()))
    }

    /// The config document to change and write back: [`Self::read_config_document`], with a
    /// current profile still saved in the legacy `environment` file moved into
    /// `[global] profile`, so that [`Self::write_config`], which deletes that file, keeps it.
    pub fn load_config_document(&self) -> Result<DocumentMut> {
        let mut doc = self.read_config_document()?;
        let has_profile = doc
            .get("global")
            .and_then(|global| global.get(PROFILE_KEY))
            .and_then(|profile| profile.as_str())
            .is_some_and(|name| !name.trim().is_empty());
        if !has_profile && let Some(name) = legacy_saved_profile(&self.legacy_profile_file)? {
            set_saved_profile(&mut doc, Some(&name));
        }
        Ok(doc)
    }

    /// The profile saved as the current one (`restate profile use`), if any.
    pub fn saved_profile(&self) -> Result<Option<String>> {
        saved_profile(&self.config_file, &self.legacy_profile_file)
    }

    /// Save `profile` as the current one, in `[global] profile` of the config file.
    pub fn save_profile(&self, profile: &str) -> Result<()> {
        let mut doc = self.load_config_document()?;
        set_saved_profile(&mut doc, Some(profile));
        self.write_config(&doc.to_string())
    }

    /// Write the config file, and drop the legacy `environment` file: the config file is the
    /// only place the current profile is saved from now on.
    pub fn write_config(&self, config: &str) -> Result<()> {
        write_config_atomic(&self.config_file, config)?;
        match std::fs::remove_file(&self.legacy_profile_file) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err).with_context(|| {
                format!("Failed to remove {}", self.legacy_profile_file.display())
            }),
        }
    }
}

/// Atomically write `config_file` with `0600` permissions on Unix.
pub(crate) fn write_config_atomic(config_file: &Path, config: &str) -> Result<()> {
    // Follow symlinks (e.g. dotfile managers) so persist() updates the target instead of replacing
    // the symlink itself with a regular file.
    let config_file =
        std::fs::canonicalize(config_file).unwrap_or_else(|_| config_file.to_path_buf());
    let parent = match config_file.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    std::fs::create_dir_all(parent)
        .with_context(|| format!("Failed to create {}", parent.display()))?;

    let mut temp = tempfile::NamedTempFile::new_in(parent)
        .with_context(|| format!("Failed to create temporary file in {}", parent.display()))?;

    #[cfg(unix)]
    {
        let perms = std::fs::Permissions::from_mode(0o600);
        std::fs::set_permissions(temp.path(), perms).with_context(|| {
            format!(
                "Failed to set permissions on temporary file {}",
                temp.path().display()
            )
        })?;
    }

    temp.write_all(config.as_bytes())
        .with_context(|| format!("Failed to write {}", config_file.display()))?;
    temp.as_file()
        .sync_all()
        .with_context(|| format!("Failed to sync {}", config_file.display()))?;
    temp.persist(&config_file)
        .map_err(|err| err.error)
        .with_context(|| format!("Failed to write {}", config_file.display()))?;

    Ok(())
}

/// Set (or with `None`, clear) the current profile in a config document.
pub fn set_saved_profile(doc: &mut DocumentMut, profile: Option<&str>) {
    match profile {
        Some(profile) => {
            doc["global"].or_insert(table())[PROFILE_KEY] = value(profile);
        }
        None => {
            if let Some(global) = doc.get_mut("global").and_then(|item| item.as_table_mut()) {
                global.remove(PROFILE_KEY);
            }
        }
    }
}

/// The profiles of the config file, `local` built in, unselected.
fn profiles_figment(config_file: &Path) -> Figment {
    let figment = Figment::from(Serialized::defaults(CliConfig::default()))
        .merge(Serialized::from(CliConfig::local(), LOCAL_PROFILE));
    if config_file.is_file() {
        figment.merge(Toml::file_exact(config_file).nested())
    } else {
        figment
    }
}

/// The profiles a figment defines, without the config file's shared sections.
fn defined_profiles(figment: &Figment) -> impl Iterator<Item = &Profile> {
    figment
        .profiles()
        .filter(|p| !is_reserved(p.as_str().as_str()))
}

/// The error for a profile the config file doesn't define, selected by `source`.
fn missing_profile(config_file: &Path, profile: &Profile, source: &str) -> anyhow::Error {
    let figment = profiles_figment(config_file);
    let names: Vec<String> = defined_profiles(&figment)
        .map(ToString::to_string)
        .collect();
    crate::error::RestateCliError::not_found(format!(
        "No profile \"{profile}\" (from {source}) in {}; the profiles are: [{}]",
        config_file.display(),
        names.join(", ")
    ))
    .into()
}

/// The server the `RESTATE_*` variables describe, when any of them is set: URLs from
/// `RESTATE_ADMIN_URL` / `RESTATE_INGRESS_URL`, else from `RESTATE_HOST` (and
/// `RESTATE_HOST_SCHEME`), else those of `local`; the token from `RESTATE_AUTH_TOKEN`.
fn adhoc_config(os_env: &OsEnv) -> Result<Option<CliConfig>> {
    if ADHOC_VARS.iter().all(|var| os_env.get(var).is_none()) {
        return Ok(None);
    }
    let host = os_env.get(RESTATE_HOST_ENV);
    let admin_url = os_env.get(ADMIN_URL_ENV);
    let ingress_url = os_env.get(INGRESS_URL_ENV);
    let bearer_token = os_env.get(RESTATE_AUTH_TOKEN_ENV);
    let scheme = os_env
        .get(RESTATE_HOST_SCHEME_ENV)
        .unwrap_or_else(|| RESTATE_HOST_SCHEME_DEFAULT.to_owned());
    fn parse<P: restate_types::net::address::ListenerPort>(
        url: &str,
        variable: &str,
    ) -> Result<AdvertisedAddress<P>> {
        url.parse()
            .map_err(|err| anyhow!("${variable} isn't a valid URL ({url}): {err}"))
    }
    let local = CliConfig::local();
    let admin_base_url = match (&admin_url, &host) {
        (Some(url), _) => Some(parse(url, ADMIN_URL_ENV)?),
        (None, Some(host)) => Some(parse(
            &format!("{scheme}://{host}:9070/"),
            RESTATE_HOST_ENV,
        )?),
        (None, None) => local.admin_base_url,
    };
    let ingress_base_url = match (&ingress_url, &host) {
        (Some(url), _) => Some(parse(url, INGRESS_URL_ENV)?),
        (None, Some(host)) => Some(parse(
            &format!("{scheme}://{host}:8080/"),
            RESTATE_HOST_ENV,
        )?),
        (None, None) => local.ingress_base_url,
    };
    Ok(Some(CliConfig {
        environment_type: EnvironmentType::Default,
        admin_base_url,
        ingress_base_url,
        bearer_token,
        cloud: CloudConfig::default(),
    }))
}

/// `[global] profile` of the config file, else the legacy `environment` file.
fn saved_profile(config_file: &Path, legacy_file: &Path) -> Result<Option<String>> {
    if config_file.is_file() {
        let config: toml::Value = toml::from_str(
            &std::fs::read_to_string(config_file)
                .with_context(|| format!("Failed to read {}", config_file.display()))?,
        )
        .with_context(|| format!("Failed to parse {} as TOML", config_file.display()))?;
        let saved = config
            .get("global")
            .and_then(|global| global.get(PROFILE_KEY))
            .and_then(toml::Value::as_str)
            .map(str::trim)
            .filter(|name| !name.is_empty());
        if let Some(saved) = saved {
            return Ok(Some(saved.to_owned()));
        }
    }
    legacy_saved_profile(legacy_file)
}

/// The profile saved in the legacy `environment` file, if any.
fn legacy_saved_profile(legacy_file: &Path) -> Result<Option<String>> {
    if !legacy_file.is_file() {
        return Ok(None);
    }
    let saved = std::fs::read_to_string(legacy_file)
        .with_context(|| format!("Failed to read {}", legacy_file.display()))?;
    let saved = saved.trim();
    Ok((!saved.is_empty()).then(|| saved.to_owned()))
}

#[cfg(not(windows))]
fn default_config_home() -> Result<PathBuf> {
    use anyhow::Context;

    Ok(dirs::home_dir()
        .context("Could not detect the home directory")?
        .join(".config")
        .join("restate"))
}

#[cfg(windows)]
fn default_config_home() -> Result<PathBuf> {
    use anyhow::Context;
    Ok(dirs::config_local_dir()
        .context("Could not detect the local configuration directory")?
        .join("Restate"))
}

#[cfg(test)]
mod tests {
    use restate_cli_util::OsEnv;

    use super::*;

    #[test]
    fn config_home_order() -> Result<()> {
        let mut os_env = OsEnv::default();
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default())?;

        let default_home = default_config_home()?;

        // By default, config home is the default
        assert_eq!(cli_env.config_home, default_home);

        assert_eq!(cli_env.config_file, default_home.join(CONFIG_FILENAME));

        // RESTATE_CLI_CONFIG_HOME overrides the default home
        let new_home = PathBuf::from("/random/path");
        // Overriding the config home impacts everything
        os_env.insert(CLI_CONFIG_HOME_ENV, new_home.display().to_string());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default())?;
        assert_eq!(cli_env.config_home, new_home);
        assert_eq!(cli_env.config_file, new_home.join(CONFIG_FILENAME));

        // RESTATE_CLI_CONFIG_FILE overrides the config file only!
        os_env.clear();
        let new_config_file = PathBuf::from("/to/infinity/and/beyond.toml");
        os_env.insert(CLI_CONFIG_FILE_ENV, new_config_file.display().to_string());

        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default())?;
        // Notice that the config home is the default
        assert_eq!(cli_env.config_home, default_home);
        assert_eq!(cli_env.config_file, new_config_file);

        Ok(())
    }

    #[test]
    fn the_variables_make_a_profile_of_their_own() -> Result<()> {
        let mut os_env = OsEnv::default();
        // avoid using any files from the test runner
        os_env.insert(CLI_CONFIG_HOME_ENV, "/dev/null".into());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default())?;
        assert_eq!(cli_env.profile, LOCAL_PROFILE);
        assert_eq!(
            cli_env.admin_base_url()?.to_string(),
            "http://127.0.0.1:9070/"
        );
        assert_eq!(
            cli_env.admin_base_url()?.to_string(),
            "http://127.0.0.1:9070/"
        );

        // RESTATE_HOST templates both URLs
        os_env.insert(RESTATE_HOST_ENV, "example.com".to_string());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default())?;
        assert_eq!(cli_env.profile, VARIABLES_PROFILE);
        assert!(matches!(cli_env.profile_source, ProfileSource::Variables));
        assert_eq!(
            cli_env.ingress_base_url()?.to_string(),
            "http://example.com:8080/"
        );
        assert_eq!(
            cli_env.admin_base_url()?.to_string(),
            "http://example.com:9070/"
        );

        // RESTATE_INGRESS_URL / RESTATE_ADMIN_URL beat RESTATE_HOST
        os_env.insert(INGRESS_URL_ENV, "https://api.restate.dev:4567".to_string());
        os_env.insert(ADMIN_URL_ENV, "https://admin.restate.dev:4567".to_string());
        os_env.insert(RESTATE_HOST_SCHEME_ENV, "https".to_string());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default())?;
        assert_eq!(
            cli_env.ingress_base_url()?.to_string(),
            "https://api.restate.dev:4567/"
        );
        assert_eq!(
            cli_env.admin_base_url()?.to_string(),
            "https://admin.restate.dev:4567/"
        );

        // ... but -e wins over the variables
        let opts = GlobalOpts {
            profile: Some(LOCAL_PROFILE),
        };
        let cli_env = CliEnv::load_from_env(&os_env, &opts)?;
        assert_eq!(cli_env.profile, LOCAL_PROFILE);
        assert_eq!(
            cli_env.admin_base_url()?.to_string(),
            "http://127.0.0.1:9070/"
        );
        Ok(())
    }

    /// A config home with `config` as the config file, and the environment pointing at it.
    fn home_with(config: &str) -> (tempfile::TempDir, OsEnv<'static>) {
        let home = restate_test_util::tempdir().unwrap();
        std::fs::write(home.path().join(CONFIG_FILENAME), config).unwrap();
        let mut os_env = OsEnv::default();
        os_env.insert(CLI_CONFIG_HOME_ENV, home.path().display().to_string());
        (home, os_env)
    }

    const STAGING: &str = "[staging]\nadmin_base_url = \"https://staging:9070\"\n";

    fn with_profile(profile: &str) -> GlobalOpts {
        GlobalOpts {
            profile: Some(Profile::new(profile)),
        }
    }

    #[test]
    fn a_profile_flag_naming_no_profile_fails() {
        let (_home, os_env) = home_with(STAGING);
        let err = CliEnv::load_from_env(&os_env, &with_profile("typo"))
            .err()
            .unwrap()
            .to_string();
        assert!(
            err.starts_with("No profile \"typo\" (from -p/--profile)")
                && err.ends_with("the profiles are: [local, staging]"),
            "{err}"
        );
    }

    #[test]
    fn restate_profile_naming_no_profile_fails() {
        let (_home, mut os_env) = home_with(STAGING);
        os_env.insert(PROFILE_ENV, "typo".into());
        let err = CliEnv::load_from_env(&os_env, &GlobalOpts::default())
            .err()
            .unwrap()
            .to_string();
        assert!(
            err.starts_with("No profile \"typo\" (from $RESTATE_PROFILE)"),
            "{err}"
        );
    }

    #[test]
    fn a_saved_profile_that_no_longer_exists_falls_back_to_local() {
        let (_home, os_env) = home_with(&format!("[global]\nprofile = \"gone\"\n\n{STAGING}"));
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert_eq!(
            (cli_env.profile, cli_env.warnings),
            (
                LOCAL_PROFILE,
                vec![
                    "The current profile \"gone\" doesn't exist; using \"local\" instead. \
                     Pick another with `restate profile use`"
                        .to_owned()
                ]
            )
        );
    }

    #[test]
    fn the_profile_flag_warns_about_the_variables_it_ignores() {
        let (_home, mut os_env) = home_with(STAGING);
        os_env.insert(RESTATE_AUTH_TOKEN_ENV, "token".into());
        let cli_env = CliEnv::load_from_env(&os_env, &with_profile("staging")).unwrap();
        assert_eq!(
            cli_env.warnings,
            vec!["Ignoring $RESTATE_AUTH_TOKEN: -p/--profile selects profile \"staging\""]
        );
    }

    #[test]
    fn the_profile_flag_doesnt_parse_the_variables_it_ignores() {
        let (_home, mut os_env) = home_with(STAGING);
        os_env.insert(ADMIN_URL_ENV, "not a url".into());
        assert!(CliEnv::load_from_env(&os_env, &with_profile("staging")).is_ok());
    }

    #[test]
    fn the_variables_warn_about_the_profile_they_ignore() {
        let (_home, mut os_env) =
            home_with(&format!("[global]\nprofile = \"staging\"\n\n{STAGING}"));
        os_env.insert(ADMIN_URL_ENV, "http://ci:9070".into());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert_eq!(
            cli_env.warnings,
            vec![
                "Ignoring the current profile \"staging\": using the server described by \
                 $RESTATE_ADMIN_URL"
            ]
        );
    }

    #[test]
    fn the_variables_dont_warn_about_ignoring_local() {
        let (_home, mut os_env) = home_with("[global]\nprofile = \"local\"\n");
        os_env.insert(ADMIN_URL_ENV, "http://ci:9070".into());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert!(cli_env.warnings.is_empty());
    }

    #[test]
    fn the_variables_alone_dont_warn() {
        let (_home, mut os_env) = home_with(STAGING);
        os_env.insert(ADMIN_URL_ENV, "http://ci:9070".into());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert!(cli_env.warnings.is_empty());
    }

    #[tokio::test]
    async fn a_token_alone_targets_localhost_and_beats_the_selected_profile() {
        let home = tempfile::tempdir().unwrap();
        let mut os_env = OsEnv::default();
        os_env.insert(CLI_CONFIG_HOME_ENV, home.path().display().to_string());
        std::fs::write(
            home.path().join(CONFIG_FILENAME),
            "[global]\nprofile = \"staging\"\n\n[staging]\nadmin_base_url = \"https://staging:9070\"\nbearer_token = \"staging-token\"\n",
        )
        .unwrap();
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert_eq!(cli_env.profile, Profile::new("staging"));
        assert_eq!(
            cli_env.bearer_token().await.unwrap().as_deref(),
            Some("staging-token")
        );

        os_env.insert(RESTATE_AUTH_TOKEN_ENV, "token".to_string());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert_eq!(cli_env.profile, VARIABLES_PROFILE);
        assert_eq!(
            cli_env.bearer_token().await.unwrap().as_deref(),
            Some("token")
        );
        assert_eq!(
            cli_env.admin_base_url().unwrap().to_string(),
            "http://127.0.0.1:9070/"
        );
    }

    #[test]
    fn saved_profile_comes_from_the_config_file_then_the_legacy_file() {
        let (home, mut os_env) = home_with("");

        // Nothing saved: `local`.
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert_eq!(cli_env.profile, LOCAL_PROFILE);

        // The legacy file is still honoured.
        std::fs::write(
            home.path().join(CONFIG_FILENAME),
            "[old]\n[staging]\n[old-var]\n[new-var]\n",
        )
        .unwrap();
        std::fs::write(home.path().join(LEGACY_PROFILE_FILENAME), "old\n").unwrap();
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert_eq!(cli_env.profile, Profile::new("old"));

        // Writing moves it into the config file and drops the legacy file.
        cli_env.save_profile("staging").unwrap();
        assert!(!home.path().join(LEGACY_PROFILE_FILENAME).exists());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert_eq!(cli_env.profile, Profile::new("staging"));
        assert_eq!(cli_env.saved_profile().unwrap().as_deref(), Some("staging"));

        // The variables beat it, the former name still works, the new one wins.
        os_env.insert(LEGACY_PROFILE_ENV, "old-var".into());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert_eq!(cli_env.profile, Profile::new("old-var"));
        assert_eq!(cli_env.profile_source.to_string(), "$RESTATE_ENVIRONMENT");
        os_env.insert(PROFILE_ENV, "new-var".into());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert_eq!(cli_env.profile, Profile::new("new-var"));
        assert_eq!(cli_env.profile_source.to_string(), "$RESTATE_PROFILE");
    }

    #[test]
    fn writing_the_config_keeps_the_profile_of_the_legacy_file() {
        let (home, os_env) = home_with(&format!("{STAGING}\n[other]\n[third]\n"));
        let legacy_file = home.path().join(LEGACY_PROFILE_FILENAME);
        std::fs::write(&legacy_file, "staging\n").unwrap();
        let load = || CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();

        // Any write that leaves the current profile alone (`restate cloud login` keeping it,
        // `restate profile add`, removing another profile) moves it into the config file.
        let cli_env = load();
        let mut doc = cli_env.load_config_document().unwrap();
        doc.remove("other");
        cli_env.write_config(&doc.to_string()).unwrap();
        assert!(!legacy_file.exists());
        let cli_env = load();
        assert_eq!(cli_env.profile, Profile::new("staging"));
        assert!(cli_env.warnings.is_empty());

        // Removing the current profile still clears it.
        std::fs::write(&legacy_file, "third\n").unwrap();
        std::fs::write(
            home.path().join(CONFIG_FILENAME),
            format!("{STAGING}\n[third]\n"),
        )
        .unwrap();
        let cli_env = load();
        let mut doc = cli_env.load_config_document().unwrap();
        doc.remove("third");
        set_saved_profile(&mut doc, None);
        cli_env.write_config(&doc.to_string()).unwrap();
        assert_eq!(load().saved_profile().unwrap(), None);
    }

    #[tokio::test]
    async fn cloud_credentials_come_from_the_profiles_user() {
        use base64::Engine;
        let token = |exp: i64| {
            format!(
                "h.{}.s",
                base64::prelude::BASE64_URL_SAFE_NO_PAD.encode(format!("{{\"exp\":{exp}}}"))
            )
        };
        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join(CONFIG_FILENAME),
            format!(
                "[global.cloud.users.u1]\nemail = \"alice@acme.dev\"\naccess_token = \"{alice}\"\n\n[global.cloud.users.u2]\naccess_token = \"{expired}\"\n\n[alice]\nenvironment_type = \"cloud\"\ncloud = {{ user_id = \"u1\", account_id = \"a\", environment_id = \"e\" }}\n\n[bob]\nenvironment_type = \"cloud\"\ncloud = {{ user_id = \"u2\", account_id = \"a\", environment_id = \"e\" }}\n\n[nobody]\nenvironment_type = \"cloud\"\ncloud = {{ user_id = \"u3\", account_id = \"a\", environment_id = \"e\" }}\n\n[old]\nenvironment_type = \"cloud\"\ncloud = {{ account_id = \"a\", environment_id = \"e\" }}\n",
                alice = token(4_000_000_001),
                expired = token(1),
            ),
        )
        .unwrap();
        let mut os_env = OsEnv::default();
        os_env.insert(CLI_CONFIG_HOME_ENV, home.path().display().to_string());
        let load = |profile: &str| {
            CliEnv::load_from_env(
                &os_env,
                &GlobalOpts {
                    profile: Some(Profile::new(profile)),
                },
            )
            .unwrap()
        };

        assert_eq!(
            load("alice").cloud_access_token().await.unwrap(),
            token(4_000_000_001)
        );
        assert_eq!(
            load("alice").bearer_token().await.unwrap(),
            Some(token(4_000_000_001))
        );
        let old = load("old")
            .cloud_access_token()
            .await
            .unwrap_err()
            .to_string();
        assert!(old.contains("older CLI"), "{old}");
        let expired = load("bob")
            .cloud_access_token()
            .await
            .unwrap_err()
            .to_string();
        assert!(
            expired.contains("u2") && expired.contains("expired"),
            "{expired}"
        );
        let missing = load("nobody")
            .cloud_access_token()
            .await
            .unwrap_err()
            .to_string();
        assert!(
            missing.contains("No Restate Cloud credentials for user u3"),
            "{missing}"
        );
    }

    #[test]
    fn bearer_token_applied() {
        let mut os_env = OsEnv::default();
        // avoid using any files from the test runner
        os_env.insert(CLI_CONFIG_HOME_ENV, "/dev/null".into());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert_eq!(cli_env.config.bearer_token, None);

        os_env.clear();
        os_env.insert(RESTATE_AUTH_TOKEN_ENV, "token".to_string());
        let cli_env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        assert_eq!(cli_env.config.bearer_token, Some("token".to_string()));
    }

    #[cfg(unix)]
    #[test]
    fn write_config_atomic_preserves_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("dotfiles-restate.toml");
        std::fs::write(&target, "[global]\n").unwrap();
        let link = dir.path().join(CONFIG_FILENAME);
        std::os::unix::fs::symlink(&target, &link).unwrap();

        write_config_atomic(&link, "[global]\nprofile = \"prod\"\n").unwrap();

        assert!(
            std::fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            std::fs::read_to_string(&target).unwrap(),
            "[global]\nprofile = \"prod\"\n"
        );
    }
}

// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use anyhow::Result;
use cling::prelude::*;
use figment::Profile;

use crate::cli_env::{CliConfig, CliEnv, EnvironmentType, LOCAL_PROFILE};
use crate::console::choose_fuzzy;
use crate::error::RestateCliError;
use crate::ui::fmt::{Field, Formatter, IncludeFormatting, Outcome, OutputFormatter};

use super::sections::{is_local, is_reserved, profile_choices};

/// Select the profile for later commands; overridden by -p and $RESTATE_PROFILE
///
/// The name is one of the CLI config file's profiles (see `restate profile list`), or
/// `local` (a server on this machine). Without a name, asks to pick one. The choice is saved
/// in the config file.
#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_use")]
#[command(after_help = after_help!(
    examples: [
        "restate profile use prod",
        "restate profile use local     # back to the server on this machine",
        "restate profile use           # pick one",
    ],
    learn_more: "https://docs.restate.dev/references/cli-config",
))]
pub struct Use {
    /// Name of the profile to switch to; asked for when omitted
    pub(crate) name: Option<String>,
}

pub async fn run_use(State(env): State<CliEnv>, opts: &Use) -> Result<()> {
    let doc = env.load_config_document()?;
    let names = profile_choices(&doc);

    let name = match &opts.name {
        Some(name) if is_local(name) || (!is_reserved(name) && doc.contains_key(name)) => {
            name.clone()
        }
        Some(name) => {
            return Err(RestateCliError::not_found(format!(
                "No profile \"{name}\" in {}; the profiles are: [{}]",
                env.config_file.display(),
                names.join(", ")
            ))
            .with_next_step("restate profile list", "see the profiles")
            .with_next_step("restate profile add", "add one")
            .into());
        }
        None => {
            let saved = env.saved_profile()?;
            let local = LOCAL_PROFILE.as_str();
            let current = saved.as_deref().map(|name| {
                if LOCAL_PROFILE == name {
                    local.as_str()
                } else {
                    name
                }
            });
            let mut labels = Vec::with_capacity(names.len());
            for name in &names {
                let config = CliEnv::profile_config(&env.config_file, &Profile::new(name))?;
                labels.push(format_profile_label(&doc, config.as_ref(), name, current));
            }
            let default_index = current.and_then(|cur| names.iter().position(|name| name == cur));
            names[choose_fuzzy("Select a profile:", &labels, default_index)?].clone()
        }
    };

    let changed = env.saved_profile()?.as_deref() != Some(name.as_str());
    if changed {
        env.save_profile(&name)?;
    }

    let mut f = Formatter::new();
    f.detail(
        "profile",
        [
            ("name", Field::new(name.as_str())),
            (
                "config_file",
                Field::new(env.config_file.display().to_string()),
            ),
            ("changed", Field::json_only(changed)),
        ],
    );
    f.outcome(
        "result",
        Field::with_display(
            "selected",
            if changed {
                format!("Current profile is now \"{name}\"")
            } else {
                format!("\"{name}\" is already the current profile")
            },
        ),
        Outcome::Success,
    );
    f.next_step(
        "restate whoami",
        "check the server it points to",
        IncludeFormatting::Yes,
    );
    f.finish()
}

/// `user/account/environment` of a Cloud profile, by name, for the picker: what its name
/// was at import, shown when it was renamed.
fn cloud_summary(doc: &toml_edit::DocumentMut, name: &str) -> Option<String> {
    let cloud = doc.get(name)?.get("cloud")?;
    let field = |key: &str| cloud.get(key).and_then(toml_edit::Item::as_str);
    let user = field("user_id").and_then(|id| {
        doc.get("global")?
            .get("cloud")?
            .get("users")?
            .get(id)?
            .get("email")?
            .as_str()
            .or(Some(id))
    });
    let (account, environment) = (field("account_name")?, field("environment_name")?);
    Some(match user {
        Some(user) => format!("{user}/{account}/{environment}"),
        None => format!("{account}/{environment}"),
    })
}

fn short_api_label(url: &url::Url) -> String {
    if url.scheme() == "https"
        && url.port().is_none()
        && url.path() == "/"
        && url.query().is_none()
        && let Some(host) = url.host_str()
    {
        return host.to_owned();
    }
    url.as_str().trim_end_matches('/').to_owned()
}

fn format_profile_label(
    doc: &toml_edit::DocumentMut,
    config: Option<&CliConfig>,
    name: &str,
    current: Option<&str>,
) -> String {
    let mut label = name.to_owned();
    if let Some(summary) = cloud_summary(doc, name).filter(|s| s != name) {
        label.push_str(&format!("  ({summary})"));
    }
    if let Some(cfg) = config
        && matches!(cfg.environment_type, EnvironmentType::Cloud)
        && let Some(url) = cfg.cloud.custom_api_base_url()
    {
        label.push_str(&format!(" [{}]", short_api_label(url)));
    }
    if current == Some(name) {
        label.push_str(" (current)");
    }
    label
}

#[cfg(test)]
mod tests {
    use restate_cli_util::OsEnv;

    use super::*;
    use crate::app::GlobalOpts;
    use crate::cli_env::{CLI_CONFIG_HOME_ENV, CONFIG_FILENAME};

    #[test]
    fn format_profile_label_includes_custom_api_endpoint_only_when_overridden() {
        let toml = concat!(
            "[global.cloud.users.u1]\nemail = \"pavel@restate.dev\"\naccess_token = \"tok\"\n\n",
            "[prod_prof]\nenvironment_type = \"cloud\"\ncloud = { user_id = \"u1\", account_id = \"a1\", account_name = \"acct\", environment_id = \"e1\", environment_name = \"prod\" }\n\n",
            "[dev_prof]\nenvironment_type = \"cloud\"\ncloud = { user_id = \"u1\", account_id = \"a2\", account_name = \"acct\", environment_id = \"e2\", environment_name = \"hooks\", api_base_url = \"https://api.dev.restate.cloud\" }\n\n",
            "[local_api_prof]\nenvironment_type = \"cloud\"\ncloud = { user_id = \"u1\", account_id = \"a3\", account_name = \"acct\", environment_id = \"e3\", environment_name = \"test\", api_base_url = \"http://127.0.0.1:8080\" }\n",
        );
        let doc: toml_edit::DocumentMut = toml.parse().unwrap();
        let home = restate_test_util::tempdir().unwrap();
        std::fs::write(home.path().join(CONFIG_FILENAME), toml).unwrap();
        let mut os_env = OsEnv::default();
        os_env.insert(CLI_CONFIG_HOME_ENV, home.path().display().to_string());
        let env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();

        let cfg =
            |name: &str| CliEnv::profile_config(&env.config_file, &Profile::new(name)).unwrap();

        assert_eq!(
            format_profile_label(&doc, cfg("local").as_ref(), "local", Some("dev_prof")),
            "local"
        );
        assert_eq!(
            format_profile_label(
                &doc,
                cfg("prod_prof").as_ref(),
                "prod_prof",
                Some("dev_prof")
            ),
            "prod_prof  (pavel@restate.dev/acct/prod)"
        );
        assert_eq!(
            format_profile_label(&doc, cfg("dev_prof").as_ref(), "dev_prof", Some("dev_prof")),
            "dev_prof  (pavel@restate.dev/acct/hooks) [api.dev.restate.cloud] (current)"
        );
        assert_eq!(
            format_profile_label(
                &doc,
                cfg("local_api_prof").as_ref(),
                "local_api_prof",
                Some("dev_prof")
            ),
            "local_api_prof  (pavel@restate.dev/acct/test) [http://127.0.0.1:8080]"
        );
    }
}

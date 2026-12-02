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

use crate::{
    cli_env::{CliConfig, CliEnv, EnvironmentType, LOCAL_PROFILE, ProfileSource},
    ui::fmt::{Field, Formatter, IfEmpty, IncludeFormatting, OutputFormatter},
};

use super::sections::list_profiles;

/// List the profiles of the CLI config file, marking the current one
///
/// Cloud profiles show the user (email), account and environment they reach; ids are in
/// the JSON output. `restate profile describe` shows a profile's URLs.
#[derive(Run, Parser, Collect, Clone)]
#[cling(run = "run_list")]
#[command(after_help = after_help!(
    learn_more: "https://docs.restate.dev/references/cli-config",
))]
#[clap(visible_alias = "ls")]
pub struct List {}

pub async fn run_list(State(env): State<CliEnv>, _opts: &List) -> Result<()> {
    let mut names = vec![LOCAL_PROFILE.as_str().to_string()];
    names.extend(list_profiles(&env.load_config_document()?));

    let mut entries = Vec::with_capacity(names.len());
    for name in names {
        let profile = Profile::new(&name);
        let Some(config) = CliEnv::profile_config(&env.config_file, &profile)? else {
            continue;
        };
        entries.push((name, config));
    }
    let (headers, rows) = build_profile_table(&env, &entries);

    let mut f = Formatter::new();
    f.table("profiles", &headers, rows, IfEmpty::Nothing);
    f.next_step(
        "restate profile use <name>",
        "switch to another profile",
        IncludeFormatting::No,
    );
    f.next_step(
        "restate profile describe <name>",
        "see a profile's URLs",
        IncludeFormatting::No,
    );
    f.finish()
}

fn build_profile_table(
    env: &CliEnv,
    entries: &[(String, CliConfig)],
) -> (Vec<&'static str>, Vec<Vec<Field>>) {
    let show_api_base_url = entries
        .iter()
        .any(|(_, config)| custom_api_base_url(config).is_some());
    let mut headers = vec!["current", "name", "type", "user", "account", "environment"];
    if show_api_base_url {
        headers.push("api_base_url");
    }

    let mut rows = Vec::with_capacity(entries.len());
    for (name, config) in entries {
        let profile = Profile::new(name);
        let current =
            profile == env.profile && !matches!(env.profile_source, ProfileSource::Variables);
        let (user, account, environment) = cloud_columns(config);
        let mut row = vec![
            Field::with_display(current, if current { "*" } else { "" }),
            Field::new(name),
            Field::new(match config.environment_type {
                EnvironmentType::Default => "self_hosted",
                EnvironmentType::Cloud => "cloud",
            }),
            user,
            account,
            environment,
        ];
        if show_api_base_url {
            let api_base_url = match custom_api_base_url(config) {
                Some((raw, display)) => Field::with_display(raw, display),
                None => Field::with_display(None::<String>, ""),
            };
            row.push(api_base_url);
        }
        rows.push(row);
    }

    (headers, rows)
}

/// Returns `(json_value, trimmed_display)` when a Cloud profile overrides `api_base_url`.
pub(super) fn custom_api_base_url(config: &CliConfig) -> Option<(&str, &str)> {
    if !matches!(config.environment_type, EnvironmentType::Cloud) {
        return None;
    }
    let raw = config.cloud.custom_api_base_url()?.as_str();
    Some((raw, raw.trim_end_matches('/')))
}

/// The user, account and environment of a Cloud profile: names for humans (ids when a
/// profile predates them), both in JSON; blank for other profiles.
pub(super) fn cloud_columns(config: &CliConfig) -> (Field, Field, Field) {
    let named = |id: Option<&str>, name: Option<&str>| match id {
        Some(id) => Field::with_display(
            serde_json::json!({ "id": id, "name": name }),
            name.unwrap_or(id).to_owned(),
        ),
        None => Field::with_display(None::<String>, ""),
    };
    let info = config.cloud.environment_info.as_ref();
    let user_id = info.and_then(|info| info.user_id.as_deref());
    (
        named(
            user_id,
            user_id
                .and_then(|id| config.cloud.users.get(id))
                .and_then(|user| user.email.as_deref()),
        ),
        named(
            info.map(|info| info.account_id.as_str()),
            info.and_then(|info| info.account_name.as_deref()),
        ),
        named(
            info.map(|info| info.environment_id.as_str()),
            info.and_then(|info| info.environment_name.as_deref()),
        ),
    )
}

#[cfg(test)]
mod tests {
    use restate_cli_util::OsEnv;

    use super::*;
    use crate::app::GlobalOpts;
    use crate::cli_env::{CLI_CONFIG_HOME_ENV, CONFIG_FILENAME};

    fn load_entries(toml: &str) -> (CliEnv, Vec<(String, CliConfig)>) {
        let home = restate_test_util::tempdir().unwrap();
        std::fs::write(home.path().join(CONFIG_FILENAME), toml).unwrap();
        let mut os_env = OsEnv::default();
        os_env.insert(CLI_CONFIG_HOME_ENV, home.path().display().to_string());
        let env = CliEnv::load_from_env(&os_env, &GlobalOpts::default()).unwrap();
        let mut entries = Vec::new();
        for name in ["local"]
            .into_iter()
            .map(str::to_owned)
            .chain(list_profiles(&env.load_config_document().unwrap()))
        {
            if let Some(cfg) =
                CliEnv::profile_config(&env.config_file, &Profile::new(&name)).unwrap()
            {
                entries.push((name, cfg));
            }
        }
        (env, entries)
    }

    #[test]
    fn build_profile_table_shows_api_base_url_only_when_customized() {
        let (prod_env, prod_entries) = load_entries(
            "[prod_prof]\nenvironment_type = \"cloud\"\ncloud = { user_id = \"u1\", account_id = \"a1\", environment_id = \"e1\" }\n",
        );
        let (headers, rows) = build_profile_table(&prod_env, &prod_entries);
        assert_eq!(
            headers,
            vec!["current", "name", "type", "user", "account", "environment"]
        );
        assert!(rows.iter().all(|row| row.len() == 6));

        let (mixed_env, mixed_entries) = load_entries(
            "[prod_prof]\nenvironment_type = \"cloud\"\ncloud = { user_id = \"u1\", account_id = \"a1\", environment_id = \"e1\" }\n\n[dev_prof]\nenvironment_type = \"cloud\"\ncloud = { user_id = \"u2\", account_id = \"a2\", environment_id = \"e2\", api_base_url = \"https://api.dev.restate.cloud\" }\n",
        );
        let (headers, rows) = build_profile_table(&mixed_env, &mixed_entries);
        assert_eq!(
            headers,
            vec![
                "current",
                "name",
                "type",
                "user",
                "account",
                "environment",
                "api_base_url",
            ]
        );
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().all(|row| row.len() == 7));
        assert_eq!(custom_api_base_url(&mixed_entries[0].1), None);
        assert_eq!(custom_api_base_url(&mixed_entries[1].1), None);
        assert_eq!(
            custom_api_base_url(&mixed_entries[2].1),
            Some((
                "https://api.dev.restate.cloud/",
                "https://api.dev.restate.cloud"
            ))
        );
    }
}

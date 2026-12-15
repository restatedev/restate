// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod create_token;
mod key_proof;

use cling::prelude::*;

/// Exchange a Restate Cloud API key or login for short-lived Scoped Access Tokens
#[derive(Run, Subcommand, Clone)]
pub enum Auth {
    #[clap(alias = "mint")]
    CreateToken(create_token::CreateToken),
}

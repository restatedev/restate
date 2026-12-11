// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Debug;
use std::sync::Arc;

use restate_limiter::rule_book::RuleBookObserver;
use restate_metadata_store::MetadataStoreClient;
use restate_storage_query_api::QueryEngineTable;
use restate_types::live::Live;
use restate_types::schema::deployment::DeploymentResolver;
use restate_types::schema::service::ServiceMetadataResolver;

use crate::BuildError;
use crate::blob::SysBlobTable;
use crate::context::SelectPartitions;
use crate::deployment::schema::SysDeploymentTable;
use crate::inbox::schema::SysInboxTable;
use crate::invocation_state::schema::SysInvocationStateTable;
use crate::invocation_status::schema::SysInvocationStatusTable;
use crate::journal::schema::SysJournalTable;
use crate::journal_events::schema::SysJournalEventsTable;
use crate::locks::schema::SysLocksTable;
use crate::most_active_targets::schema::SysMostActiveTargetsTable;
use crate::promise::schema::SysPromiseTable;
use crate::remote_query_scanner_manager::RemoteScannerManager;
use crate::rules::schema::SysRulesTable;
use crate::scheduler_status::schema::SysSchedulerTable;
use crate::service::schema::{SysServiceDeploymentTable, SysServiceTable};
use crate::state::schema::StateTable;
use crate::stats::{
    StatTable, SysDeploymentStatsTable, SysScopeStatsTable, SysServiceStatsTable,
    SysVirtualObjectStatsTable,
};
use crate::user_limits::schema::SysUserLimitsTable;
use crate::vqueue_entry_status::schema::SysVqueueEntryStatusTable;
use crate::vqueue_meta::schema::SysVqueueMetaTable;
use crate::vqueues::schema::SysVqueuesTable;

use super::{RegisterTable, TableInventoryBuilder};

pub(super) const SYS_INVOCATION_VIEW: &str = "CREATE VIEW restate.public.sys_invocation as SELECT
            ss.id,
            ss.canonical_id,
            ss.vqueue_id,
            ss.target,
            ss.target_service_name,
            ss.target_service_key,
            ss.target_handler_name,
            ss.target_service_ty,
            ss.scope,
            ss.limit_key,
            ss.deployment_tag,
            ss.idempotency_key,
            ss.invoked_by,
            ss.invoked_by_service_name,
            ss.invoked_by_id,
            ss.invoked_by_subscription_id,
            ss.invoked_by_target,
            ss.restarted_from,
            ss.pinned_deployment_id,
            ss.pinned_service_protocol_version,
            ss.trace_id,
            ss.journal_size,
            ss.journal_commands_size,
            ss.created_at,
            ss.created_using_restate_version,
            ss.modified_at,
            ss.inboxed_at,
            ss.scheduled_at,
            ss.scheduled_start_at,
            ss.running_at,
            ss.completed_at,
            ss.completion_retention,
            ss.journal_retention,
            ss.suspended_waiting_for_completions,
            ss.suspended_waiting_for_signals,
            ss.suspended_waiting_future_json,

            sis.retry_count,
            sis.last_start_at,
            sis.next_retry_at,
            sis.last_attempt_deployment_id,
            sis.last_attempt_server,
            sis.last_failure,
            sis.last_failure_error_code,
            sis.last_failure_related_entry_index,
            sis.last_failure_related_entry_name,
            sis.last_failure_related_entry_type,
            sis.last_failure_related_command_index,
            sis.last_failure_related_command_name,
            sis.last_failure_related_command_type,
            sis.last_awaiting_on_future_json,

            arrow_cast(CASE
                WHEN ss.effective_status IN ('ready', 'yielded') THEN 'ready'
                WHEN ss.effective_status = 'backing-off' THEN 'backing-off'
                WHEN ss.effective_status = 'running' THEN 'running'
                WHEN ss.status = 'inboxed' THEN 'pending'
                WHEN ss.status = 'invoked' THEN 'ready'
                ELSE ss.status
            END, 'LargeUtf8') AS status,
            ss.completion_result,
            ss.completion_failure,
            ss.stage,
            ss.effective_status,
            ss.completed,
            ss.transitioned_at,
            ss.completion_failure_code
        FROM restate.public.sys_invocation_state sis
        RIGHT JOIN restate.public.sys_invocation_status ss ON ss.id = sis.id";

/// User-facing partition tables and views, optionally extended with metadata-backed tables.
///
/// Live tables are always registered. Their backend determines whether live rows are available;
/// offline backends return empty live data for restored partitions, and a partition without a
/// leader contributes no live rows. Without [`MetadataTables`], `sys_service`,
/// `sys_service_deployment`, `sys_deployment`, and `sys_rules` are absent from the catalog.
pub struct UserTables<P, M = ()> {
    partition_selector: P,
    remote_scanner_manager: RemoteScannerManager,
    metadata: M,
}

impl<P> UserTables<P> {
    pub fn new(partition_selector: P, remote_scanner_manager: RemoteScannerManager) -> Self {
        Self {
            partition_selector,
            remote_scanner_manager,
            metadata: (),
        }
    }

    pub fn with_metadata<S>(self, metadata: MetadataTables<S>) -> UserTables<P, MetadataTables<S>> {
        UserTables {
            partition_selector: self.partition_selector,
            remote_scanner_manager: self.remote_scanner_manager,
            metadata,
        }
    }
}

/// Dependencies for the service, deployment, and rule tables. Supply this group only when
/// cluster metadata is available; offline partition snapshots do not contain that metadata.
pub struct MetadataTables<S> {
    rule_book_observer: Option<Arc<dyn RuleBookObserver>>,
    schemas: Live<S>,
    metadata_store_client: MetadataStoreClient,
}

impl<S> MetadataTables<S> {
    pub fn new(
        schemas: Live<S>,
        metadata_store_client: MetadataStoreClient,
        rule_book_observer: Option<Arc<dyn RuleBookObserver>>,
    ) -> Self {
        Self {
            rule_book_observer,
            schemas,
            metadata_store_client,
        }
    }
}

impl<S> RegisterTable for MetadataTables<S>
where
    S: DeploymentResolver + ServiceMetadataResolver + Send + Sync + Debug + Clone + 'static,
{
    async fn register(&self, inventory: &mut TableInventoryBuilder<'_>) -> Result<(), BuildError> {
        inventory.add::<SysDeploymentTable>(
            "public",
            "sys_deployment",
            SysDeploymentTable::create_provider(self.schemas.clone()),
        )?;
        inventory.add::<SysServiceTable>(
            "public",
            "sys_service",
            SysServiceTable::create_provider(self.schemas.clone()),
        )?;
        inventory.add::<SysServiceDeploymentTable>(
            "public",
            "sys_service_deployment",
            SysServiceDeploymentTable::create_provider(self.schemas.clone()),
        )?;
        inventory.add::<SysRulesTable>(
            "public",
            "sys_rules",
            SysRulesTable::create_provider(
                self.metadata_store_client.clone(),
                self.rule_book_observer.clone(),
            ),
        )?;
        Ok(())
    }
}

impl<P, M> RegisterTable for UserTables<P, M>
where
    P: SelectPartitions + Clone,
    M: RegisterTable,
{
    async fn register(&self, inventory: &mut TableInventoryBuilder<'_>) -> Result<(), BuildError> {
        self.metadata.register(inventory).await?;
        macro_rules! add_partition_tables {
            ($($table:ty),+ $(,)?) => { $(
                inventory.add::<$table>("public", &<$table>::identity(), <$table>::create_provider(
                    self.partition_selector.clone(), &self.remote_scanner_manager,
                ))?;
            )+ };
        }
        add_partition_tables!(
            SysInvocationStateTable,
            SysSchedulerTable,
            SysUserLimitsTable,
            SysMostActiveTargetsTable,
            SysInvocationStatusTable,
            SysLocksTable,
            StateTable,
            SysJournalTable,
            SysJournalEventsTable,
            SysBlobTable,
            SysInboxTable,
            SysPromiseTable,
            SysVqueueMetaTable,
            SysVqueueEntryStatusTable,
            SysVqueuesTable,
        );
        macro_rules! add_statistics {
            ($($table:ty),+ $(,)?) => { $(
                inventory.add::<$table>(
                    "public",
                    &<$table>::identity(),
                    <$table>::create_provider(
                        self.partition_selector.clone(),
                        &self.remote_scanner_manager,
                    )?,
                )?;
            )+ };
        }
        add_statistics!(
            SysServiceStatsTable,
            SysDeploymentStatsTable,
            SysVirtualObjectStatsTable,
            SysScopeStatsTable,
        );
        inventory
            .add_view("sys_invocation", "public", SYS_INVOCATION_VIEW)
            .await?;

        Ok(())
    }
}

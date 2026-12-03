// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Worker-local physical capabilities and partition owner resolution.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::physical_plan::PhysicalExpr;

use restate_core::Metadata;
use restate_core::partitions::PartitionRouting;
use restate_partition_store::{PartitionStoreManager, QueryIoExecutor};
use restate_platform::sync::Mutex;
use restate_storage_query_api::ordering::OrderTerm;
use restate_storage_query_api::schema::sharding::ShardingColumn;
use restate_storage_query_api::{LogicalSchema, QueryMetadata, SelectionSchema};
use restate_types::GenerationalNodeId;
use restate_types::cluster_state::ClusterState;
use restate_types::identifiers::PartitionId;
use restate_types::nodes_config::Role;
use restate_util_string::ReString;
use restate_worker_api::ProcessorsManagerHandle;

use crate::QuerySource;
use crate::access::{DeclaredIndex, PinnedKeys, SelectPrimary, takes_null};
use crate::placement::PartitionPlacement;
use crate::sharding::PartitionSource;
use crate::table_providers::{Scan, ScanPartition};

#[derive(Clone, derive_more::Debug)]
pub struct SourceRegistry {
    #[debug(skip)]
    partition_reads: Arc<Mutex<PartitionReads>>,
    #[debug(skip)]
    partition_locator: Arc<dyn PartitionLocator>,
    partition_sources: Arc<Mutex<BTreeMap<ReString, Arc<dyn ScanPartition>>>>,
    /// How each declared source with primary lookups finds the keys a
    /// condition names, for a worker that learns keys while a query runs.
    #[debug(skip)]
    primary_access: Arc<Mutex<BTreeMap<ReString, SelectPrimary>>>,
    node_sources: Arc<Mutex<BTreeMap<ReString, Arc<dyn Scan>>>>,
    #[debug(skip)]
    metadata: Metadata,
    #[debug(skip)]
    cluster_state: ClusterState,
}

pub enum PartitionLocation {
    Local,
    Remote { node_id: GenerationalNodeId },
}

/// How this node captures its partitions for queries, with the query IO pool,
/// shared with V1, that their storage reads run on.
#[derive(Clone, Default)]
enum PartitionReads {
    #[default]
    Unavailable,
    Processors(ProcessorsManagerHandle, QueryIoExecutor),
    Offline(Arc<PartitionStoreManager>, QueryIoExecutor),
}

pub trait PartitionLocator: Send + Sync + 'static {
    fn get_partition_target_node(
        &self,
        partition_id: PartitionId,
        placement: PartitionPlacement,
    ) -> anyhow::Result<PartitionLocation>;
}

struct MetadataAwarePartitionLocator {
    partition_routing: PartitionRouting,
    metadata: Metadata,
}

pub fn create_partition_locator(
    partition_routing: PartitionRouting,
    metadata: Metadata,
) -> Arc<dyn PartitionLocator> {
    Arc::new(MetadataAwarePartitionLocator {
        partition_routing,
        metadata,
    })
}

impl PartitionLocator for MetadataAwarePartitionLocator {
    fn get_partition_target_node(
        &self,
        partition_id: PartitionId,
        placement: PartitionPlacement,
    ) -> anyhow::Result<PartitionLocation> {
        let target = if placement.requires_leader() {
            self.partition_routing
                .get_leader(partition_id)
                .map(|(node, _)| node)
        } else {
            self.partition_routing.get_node_by_partition(partition_id)
        };
        match target {
            None => anyhow::bail!("node lookup for partition {partition_id} failed"),
            Some(node_id) if node_id == self.metadata.my_node_id() => Ok(PartitionLocation::Local),
            Some(node_id) => Ok(PartitionLocation::Remote { node_id }),
        }
    }
}

struct AlwaysLocalPartitionLocator;

impl PartitionLocator for AlwaysLocalPartitionLocator {
    fn get_partition_target_node(
        &self,
        _: PartitionId,
        _: PartitionPlacement,
    ) -> anyhow::Result<PartitionLocation> {
        Ok(PartitionLocation::Local)
    }
}

impl SourceRegistry {
    /// Captures partitions through their processors; storage reads run on
    /// `query_io`, the pool V1 uses.
    pub fn register_processor_reads(
        &self,
        processors: ProcessorsManagerHandle,
        query_io: QueryIoExecutor,
    ) {
        *self.partition_reads.lock() = PartitionReads::Processors(processors, query_io);
    }

    /// Explicit offline/test capability. Production worker registration uses PPM.
    pub fn register_offline_reads(
        &self,
        stores: Arc<PartitionStoreManager>,
        query_io: QueryIoExecutor,
    ) {
        *self.partition_reads.lock() = PartitionReads::Offline(stores, query_io);
    }

    /// The query IO pool of the registered partition reads.
    pub(crate) fn query_io(&self) -> anyhow::Result<QueryIoExecutor> {
        match &*self.partition_reads.lock() {
            PartitionReads::Processors(_, query_io) | PartitionReads::Offline(_, query_io) => {
                Ok(query_io.clone())
            }
            PartitionReads::Unavailable => {
                anyhow::bail!("partition query admission is unavailable")
            }
        }
    }

    pub(crate) async fn capture_partition(
        &self,
        partition: PartitionId,
        require_leader: bool,
        metadata: Option<Arc<QueryMetadata>>,
        capture: restate_worker_api::PartitionCaptureRequirements,
    ) -> anyhow::Result<restate_worker_api::CapturedPartitionRead> {
        let access = self.partition_reads.lock().clone();
        match access {
            PartitionReads::Processors(processors, _) => {
                let metadata = metadata
                    .ok_or_else(|| anyhow::anyhow!("partition query has no execution metadata"))?;
                Ok(processors
                    .capture_partition(partition, require_leader, metadata, capture)
                    .await?)
            }
            PartitionReads::Offline(stores, _) => {
                let store = stores.get_partition_store(partition).await.ok_or_else(|| {
                    anyhow::anyhow!("partition {partition} doesn't exist on this node")
                })?;
                // No processor admits an offline read: it is admitted once its
                // store is found.
                let admitted = tokio::time::Instant::now();
                let mut timing = restate_worker_api::CaptureTiming::admitted_at(admitted);
                let storage = if capture.storage {
                    let read = store
                        .query_read(tokio_util::sync::CancellationToken::new())?
                        .0;
                    timing.snapshot = Some(restate_worker_api::CaptureSpan::since(admitted));
                    Some(read)
                } else {
                    None
                };
                Ok(restate_worker_api::CapturedPartitionRead {
                    partition,
                    storage,
                    live: restate_worker_api::CapturedPartitionState::empty(capture),
                    timing,
                })
            }
            PartitionReads::Unavailable => {
                anyhow::bail!("partition query admission is unavailable")
            }
        }
    }

    pub fn new(
        partition_locator: Arc<dyn PartitionLocator>,
        metadata: Metadata,
        cluster_state: ClusterState,
    ) -> Self {
        Self {
            partition_reads: Default::default(),
            partition_locator,
            partition_sources: Default::default(),
            primary_access: Default::default(),
            node_sources: Default::default(),
            metadata,
            cluster_state,
        }
    }

    /// The cluster metadata the planner reads, such as the nodes' versions.
    pub(crate) fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    /// Offline execution uses the same prepared sources without cluster routing.
    pub fn local_only(metadata: Metadata) -> Self {
        Self::new(
            Arc::new(AlwaysLocalPartitionLocator),
            metadata,
            ClusterState::default(),
        )
    }

    pub(crate) fn node_id(&self) -> GenerationalNodeId {
        self.metadata.my_node_id()
    }

    /// Choose one serving node for a complete logical shard. An available local
    /// source is live by construction; remote candidates require observed liveness
    /// for their exact configured generation. Roles are hard eligibility filters.
    pub(crate) fn singleton_owner(
        &self,
        role: Option<Role>,
        local_available: bool,
    ) -> anyhow::Result<GenerationalNodeId> {
        let me = self.node_id();
        if local_available && role.is_none() {
            return Ok(me);
        }
        let nodes = self.metadata.nodes_config_snapshot();
        if local_available
            && nodes
                .find_node_by_id(me)
                .is_ok_and(|node| role.is_none_or(|role| node.has_role(role)))
        {
            return Ok(me);
        }
        nodes
            .iter()
            .filter(|(_, node)| role.is_none_or(|role| node.has_role(role)))
            .map(|(_, node)| node.current_generation)
            .filter(|node| *node != me && self.cluster_state.is_alive((*node).into()))
            .min()
            .ok_or_else(|| {
                anyhow::anyhow!("no alive eligible node for unsharded source (role: {role:?})")
            })
    }

    pub(crate) fn partition_owner(
        &self,
        partition: PartitionId,
        placement: PartitionPlacement,
    ) -> anyhow::Result<GenerationalNodeId> {
        Ok(
            match self.get_partition_target_node(partition, placement)? {
                PartitionLocation::Local => self.node_id(),
                PartitionLocation::Remote { node_id } => node_id,
            },
        )
    }

    pub(crate) fn create_declared_source<T: PartitionSource>(&self) -> PartitionSourceDescriptor {
        PartitionSourceDescriptor {
            table: T::identity(),
            manager: self.clone(),
            require_leader: T::requires_leader(),
            sharding_columns: crate::sharding::exposed_sharding_columns::<T::Schema>(),
            primary_access: T::PRIMARY_ACCESS,
            pinned_keys: T::PINNED_KEYS,
            indexes: T::INDEXES
                .iter()
                .map(crate::access::IndexAccess::declared)
                .collect(),
            can_read: T::can_read,
            orders: orders::<T>(),
        }
    }

    pub(crate) fn register_declared_scanner<T: PartitionSource>(
        &self,
        scanner: Arc<dyn ScanPartition>,
    ) {
        assert!(
            !scanner.requires_leader() || T::requires_leader(),
            "declaration must satisfy the backend's serving requirements"
        );
        assert_eq!(
            scanner.supports_primary_lookup(),
            T::PRIMARY_ACCESS.is_some(),
            "source capabilities must match its declaration"
        );
        assert!(
            T::INDEXES
                .iter()
                .all(|index| scanner.supports_index(index.declared().identity())),
            "declared indexes must be readable by the source's scanner"
        );
        assert!(
            T::INDEXES.iter().all(|index| {
                restate_types::SemanticRestateVersion::current()
                    .release_is_equal_or_newer_than(&index.declared().introduced())
            }),
            "a declared index can't be newer than this binary"
        );
        if let Some(select) = T::PRIMARY_ACCESS {
            self.primary_access.lock().insert(T::identity(), select);
        }
        self.register_partition_scanner::<T>(scanner);
    }

    /// How the local source `table` finds the primary keys a condition names,
    /// if it reads by primary key.
    pub(crate) fn primary_access(&self, table: &str) -> Option<SelectPrimary> {
        self.primary_access.lock().get(table).copied()
    }

    pub fn register_partition_scanner<T: QuerySource>(&self, scanner: Arc<dyn ScanPartition>) {
        assert!(
            self.partition_sources
                .lock()
                .insert(T::identity(), scanner)
                .is_none(),
            "duplicate local partition source"
        );
    }

    pub fn register_node_scanner<T: QuerySource>(&self, scanner: Arc<dyn Scan>) {
        assert!(
            self.node_sources
                .lock()
                .insert(T::identity(), scanner)
                .is_none(),
            "duplicate local node source"
        );
    }

    /// Removes the local source of `T`, as on a worker that predates it.
    #[cfg(test)]
    pub(crate) fn unregister_partition_scanner<T: QuerySource>(&self) {
        self.partition_sources.lock().remove(&T::identity());
    }

    pub fn local_partition_scanner(&self, table: &str) -> Option<Arc<dyn ScanPartition>> {
        self.partition_sources.lock().get(table).cloned()
    }

    pub(crate) fn local_node_scanner(&self, table: &str) -> Option<Arc<dyn Scan>> {
        self.node_sources.lock().get(table).cloned()
    }

    pub fn get_partition_target_node(
        &self,
        partition_id: PartitionId,
        placement: PartitionPlacement,
    ) -> anyhow::Result<PartitionLocation> {
        self.partition_locator
            .get_partition_target_node(partition_id, placement)
    }
}

type SourceEligibility = fn(&[Arc<dyn PhysicalExpr>]) -> anyhow::Result<bool>;

/// The orders a source's key-ordered reads deliver within a partition
/// ([`NativeOrder`]), each term on the SQL column it reads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SourceOrders(pub(crate) Vec<SourceOrder>);

impl SourceOrders {
    /// The first order of plain columns, which workers that predate orders of
    /// functions declare for a primary-key scan.
    pub(crate) fn columns(&self) -> Vec<String> {
        self.0
            .iter()
            .find(|order| order.terms.iter().all(|term| term.function.is_none()))
            .map(|order| order.terms.iter().map(|term| term.column.clone()).collect())
            .unwrap_or_default()
    }
}

/// One of a source's [`SourceOrders`], as it travels to workers.
#[derive(Debug, Clone, Default, PartialEq, Eq, bilrost::Message)]
pub(crate) struct SourceOrder {
    #[bilrost(1)]
    pub(crate) terms: Vec<SourceTerm>,
}

/// A term of a [`SourceOrder`]: the column it reads and, for a function of the
/// record's ID, the function's name. A worker that doesn't know the function
/// keeps the order's terms before it.
#[derive(Debug, Clone, Default, PartialEq, Eq, bilrost::Message)]
pub(crate) struct SourceTerm {
    #[bilrost(1)]
    pub(crate) column: String,
    #[bilrost(2)]
    pub(crate) function: Option<String>,
    /// Whether a column term's column is never NULL, so that the order holds
    /// wherever a query puts NULLs.
    #[bilrost(3)]
    pub(crate) never_null: bool,
}

/// `T::ORDERS` on `T`'s SQL columns. A column term must name one of them, and a
/// function term needs an ID column the function applies to.
fn orders<T: PartitionSource>() -> SourceOrders {
    let schema = T::Schema::arrow_schema();
    let id = T::ID_COLUMN.map(|column| {
        let kind = T::Schema::SHARDING_COLUMNS
            .iter()
            .find(|sharding| sharding.column == column)
            .map(|sharding| sharding.kind);
        let name = T::Schema::sql_name(column).expect("an ID column has a SQL representation");
        (name, kind)
    });
    let term = |term: &OrderTerm| match *term {
        OrderTerm::Column(column) => {
            assert!(
                schema.field_with_name(column).is_ok(),
                "{}: no column {column} to order by",
                T::identity()
            );
            SourceTerm {
                column: column.to_owned(),
                function: None,
                never_null: T::Schema::column_from_sql(column)
                    .is_some_and(|column| !takes_null::<T::Schema>(column)),
            }
        }
        OrderTerm::Function(function) => {
            let (name, kind) = id.unwrap_or_else(|| {
                panic!("{}: {} needs an ID column", T::identity(), function.name())
            });
            assert!(
                kind.is_some_and(|kind| function.applies_to(kind)),
                "{}: {} doesn't apply to its ID column",
                T::identity(),
                function.name()
            );
            SourceTerm {
                column: name.to_owned(),
                function: Some(function.name().to_owned()),
                never_null: false,
            }
        }
    };
    SourceOrders(
        T::ORDERS
            .iter()
            .map(|order| SourceOrder {
                terms: order.iter().map(term).collect(),
            })
            .collect(),
    )
}

#[derive(Clone, derive_more::Debug)]
pub(crate) struct PartitionSourceDescriptor {
    pub table: ReString,
    pub manager: SourceRegistry,
    pub require_leader: bool,
    /// Sharding columns at ordinals of the source's (projected) Arrow schema.
    pub sharding_columns: Vec<ShardingColumn<usize>>,
    pub orders: SourceOrders,
    #[debug(skip)]
    pub primary_access: Option<SelectPrimary>,
    #[debug(skip)]
    pub pinned_keys: Option<PinnedKeys>,
    #[debug(skip)]
    pub indexes: Vec<DeclaredIndex>,
    #[debug(skip)]
    pub can_read: SourceEligibility,
}

impl PartitionSourceDescriptor {
    /// Carry sharding-column identity through the provider's ordinal projection.
    pub(crate) fn project(&self, projection: Option<&[usize]>) -> Self {
        Self {
            sharding_columns: crate::sharding::project_sharding_columns(
                &self.sharding_columns,
                projection,
            ),
            ..self.clone()
        }
    }
}

#[cfg(test)]
mod tests {
    use restate_core::TaskCenter;
    use restate_core::test_env::TestCoreEnv;
    use restate_types::Version;
    use restate_types::cluster_state::NodeState;
    use restate_types::identifiers::LeaderEpoch;
    use restate_types::logs::{Lsn, SequenceNumber};
    use restate_types::partitions::state::{
        LeadershipState, MemberState, PartitionReplicaSetStates, ReplicaSetState,
    };

    use crate::placement::StoragePlacementOptions;

    use super::*;

    #[restate_core::test]
    async fn placement_distinguishes_serving_replica_from_required_leader() {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        let me = env.metadata.my_node_id();
        TaskCenter::current()
            .cluster_state()
            .clone()
            .updater()
            .upsert_node_state(me, NodeState::Alive);
        let states = PartitionReplicaSetStates::default();
        states.note_observed_membership(
            PartitionId::MIN,
            LeadershipState::default(),
            &ReplicaSetState {
                version: Version::MIN,
                members: vec![MemberState {
                    node_id: me.as_plain(),
                    durable_lsn: Lsn::INVALID,
                }],
            },
            &None,
        );
        let locator = create_partition_locator(
            PartitionRouting::new(states.clone(), TaskCenter::current()),
            env.metadata,
        );
        let storage = PartitionPlacement::default();
        let leader_storage = PartitionPlacement {
            options: StoragePlacementOptions {
                require_leader: true,
            },
            ..storage
        };
        let live = PartitionPlacement {
            require_leader: true,
            ..storage
        };
        assert!(matches!(
            locator
                .get_partition_target_node(PartitionId::MIN, storage)
                .unwrap(),
            PartitionLocation::Local
        ));
        for placement in [leader_storage, live] {
            assert!(
                locator
                    .get_partition_target_node(PartitionId::MIN, placement)
                    .is_err()
            );
        }
        let leader = GenerationalNodeId::new(2, 7);
        states.note_observed_leader(
            PartitionId::MIN,
            LeadershipState {
                current_leader: leader,
                current_leader_epoch: LeaderEpoch::from(1),
            },
        );
        for placement in [storage, leader_storage, live] {
            assert!(
                matches!(locator.get_partition_target_node(PartitionId::MIN, placement).unwrap(), PartitionLocation::Remote { node_id } if node_id == leader)
            );
        }
    }
}

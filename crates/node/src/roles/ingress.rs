// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_core::network::tls::TcpTlsAcceptor;
use restate_core::network::{Networking, TransportConnect};
use restate_core::partitions::PartitionRouting;
use restate_core::{TaskCenter, TaskKind};
use restate_ingestion_client::IngestionClient;
use restate_ingress_http::{HyperServerIngress, InvocationClientRequestDispatcher};
use restate_types::config::IngressOptions;
use restate_types::health::HealthStatus;
use restate_types::live::{BoxLiveLoad, Live};
use restate_types::net::listener::AddressBook;
use restate_types::partition_table::PartitionTable;
use restate_types::protobuf::common::IngressStatus;
use restate_types::schema::Schema;
use restate_wal_protocol::v2::{Envelope, Raw};
use restate_worker_api::PartitionProcessorRpcClient;

type IngressHttp<T> = HyperServerIngress<
    T,
    Schema,
    InvocationClientRequestDispatcher<PartitionProcessorRpcClient<T>>,
>;

pub struct IngressRole<T> {
    ingress_http: IngressHttp<T>,
}

impl<T: TransportConnect> IngressRole<T> {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        ingress_options: BoxLiveLoad<IngressOptions>,
        ingestion_client: IngestionClient<T, Envelope<Raw>>,
        address_book: &mut AddressBook,
        health: HealthStatus<IngressStatus>,
        networking: Networking<T>,
        schema: Live<Schema>,
        partition_table: Live<PartitionTable>,
        partition_routing: PartitionRouting,
        tls: Option<TcpTlsAcceptor>,
    ) -> Self {
        let dispatcher = InvocationClientRequestDispatcher::new(PartitionProcessorRpcClient::new(
            networking,
            partition_table,
            partition_routing,
        ));
        let ingress_http = HyperServerIngress::from_options(
            ingress_options,
            ingestion_client,
            address_book.take_listeners(),
            dispatcher,
            schema,
            health,
        )
        .with_tls(tls);

        Self { ingress_http }
    }

    pub fn start(self) -> Result<(), anyhow::Error> {
        TaskCenter::spawn(
            TaskKind::HttpIngressRole,
            "ingress-http",
            self.ingress_http.run(),
        )?;

        Ok(())
    }
}

// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::common::DataFusionError;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::{RecordBatchReceiverStream, RecordBatchStreamAdapter};
use tokio::sync::mpsc::Sender;

use restate_storage_query_api::errors::SchemaNotLoaded;
use restate_types::Versioned;
use restate_types::identifiers::ServiceRevision;
use restate_types::live::Live;
use restate_types::schema::deployment::{Deployment, DeploymentResolver};

use super::schema::{SysDeploymentBuilder, SysDeploymentTable};
use crate::deployment::row::append_deployment_row;
use crate::statistics::{DEPLOYMENT_ROW_ESTIMATE, TableStatisticsBuilder};
use crate::table_providers::{GenericTableProvider, Scan};
use crate::table_util::Builder;

impl SysDeploymentTable {
    pub(crate) fn create_provider(
        resolver: Live<impl DeploymentResolver + Versioned + Send + Sync + 'static>,
    ) -> Arc<dyn TableProvider> {
        let schema = SysDeploymentBuilder::schema();
        let statistics = TableStatisticsBuilder::new(schema)
            .with_num_rows_estimate(DEPLOYMENT_ROW_ESTIMATE)
            .with_primary_key("id");
        let deployment_table = GenericTableProvider::new(
            SysDeploymentBuilder::schema(),
            Arc::new(DeploymentMetadataScanner(resolver)),
        )
        .with_statistics(statistics.build());
        Arc::new(deployment_table)
    }
}

#[derive(Clone, derive_more::Debug)]
#[debug("DeploymentMetadataScanner")]
struct DeploymentMetadataScanner<DMR>(Live<DMR>);

impl<DMR: DeploymentResolver + Versioned + Sync + Send + 'static> Scan
    for DeploymentMetadataScanner<DMR>
{
    fn check_ready(&self) -> datafusion::common::Result<()> {
        if !self.0.pinned().valid() {
            return Err(DataFusionError::External(Box::new(SchemaNotLoaded)));
        }
        Ok(())
    }

    fn scan(
        &self,
        projection: SchemaRef,
        filters: &[Expr],
        batch_size: usize,
        limit: Option<usize>,
    ) -> SendableRecordBatchStream {
        match self.try_scan(projection.clone(), filters, batch_size, limit) {
            Ok(stream) => stream,
            Err(err) => Box::pin(RecordBatchStreamAdapter::new(
                projection,
                futures::stream::once(std::future::ready(Err(err))),
            )),
        }
    }

    fn try_scan(
        &self,
        projection: SchemaRef,
        _filters: &[Expr],
        batch_size: usize,
        _limit: Option<usize>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let pinned = self.0.pinned();
        if !pinned.valid() {
            return Err(DataFusionError::External(Box::new(SchemaNotLoaded)));
        }

        let schema = projection.clone();
        let mut stream_builder = RecordBatchReceiverStream::builder(projection, 16);
        let tx = stream_builder.tx();

        let rows = pinned.get_deployments();
        stream_builder.spawn(async move {
            for_each_state(schema, tx, rows, batch_size).await;
            Ok(())
        });
        Ok(stream_builder.build())
    }
}

async fn for_each_state(
    schema: SchemaRef,
    tx: Sender<datafusion::common::Result<RecordBatch>>,
    rows: Vec<(Deployment, Vec<(String, ServiceRevision)>)>,
    batch_size: usize,
) {
    let mut builder = SysDeploymentBuilder::new(schema.clone());
    for (deployment, services) in rows {
        let service_names = services.iter().map(|(name, _)| name.as_str());
        append_deployment_row(&mut builder, deployment, service_names);
        if builder.num_rows() >= batch_size {
            let batch = builder.finish_and_new();
            if tx.send(batch).await.is_err() {
                // not sure what to do here?
                // the other side has hung up on us.
                // we probably don't want to panic, is it will cause the entire process to exit
                return;
            }
        }
    }
    if !builder.empty() {
        let result = builder.finish();
        let _ = tx.send(result).await;
    }
}

// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_storage_api::Transaction;
use restate_storage_api::schema_table::{ReadSchemaTable, WriteSchemaTable};
use restate_types::identifiers::DeploymentId;
use restate_types::invocation::ServiceType;
use restate_types::schema::SchemaKey;
use restate_types::schema::rows::{
    DeploymentEndpoint, DeploymentJsonSchemasRow, DeploymentRow, SchemaHeadRow, ServiceRow,
};
use restate_types::{ServiceName, Version};

use crate::PartitionStore;

fn endpoint(uri: &str) -> DeploymentEndpoint {
    DeploymentEndpoint::http(&uri.parse().unwrap())
}

/// Indexes follow the deployments, also within the transaction that writes them, and schemas don't
/// see each other's rows.
async fn deployments_and_indexes(store: &mut PartitionStore) {
    let schema = SchemaKey::default();
    let other = SchemaKey::try_new("tenant-42").unwrap();
    let greeter = ServiceName::new("Greeter");
    let counter = ServiceName::new("Counter");
    let [id_1, id_2, id_3] = [1, 2, 3].map(|n| DeploymentId::from_parts(n, 0));

    let v1 = DeploymentRow::mock(
        id_1,
        "http://Host:9080/a",
        Some("v1"),
        // More than one byte apart, so that the order of the revisions in the key matters
        &[("Greeter", 255), ("Counter", 1)],
    );
    let v2 = DeploymentRow::mock(id_2, "https://host:9080/a", None, &[("Greeter", 256)]);
    let elsewhere = DeploymentRow::mock(id_3, "http://host:9080/a", Some("v1"), &[("Greeter", 7)]);

    let mut txn = store.transaction();
    assert_eq!(txn.get_schema_head(&schema).await.unwrap(), None);
    let head = SchemaHeadRow {
        version: Version::from(3),
    };
    txn.put_schema_head(&schema, &head).unwrap();
    txn.put_deployment(&schema, None, &v1).unwrap();
    txn.put_deployment(&schema, None, &v2).unwrap();
    txn.put_deployment(&other, None, &elsewhere).unwrap();
    assert_eq!(
        txn.find_highest_service_revision(&schema, &greeter)
            .await
            .unwrap(),
        Some((256, id_2))
    );
    txn.commit().await.unwrap();
    drop(txn);

    assert_eq!(store.get_schema_head(&schema).await.unwrap(), Some(head));
    assert_eq!(store.get_schema_head(&other).await.unwrap(), None);
    let ids: Vec<_> = store
        .list_deployments(&schema)
        .await
        .unwrap()
        .iter()
        .map(DeploymentRow::id)
        .collect();
    assert_eq!(ids, [id_1, id_2]);
    assert_eq!(
        store
            .find_deployments_by_endpoint(&schema, &endpoint("http://host:9080/a?q"))
            .await
            .unwrap(),
        [id_1, id_2]
    );
    for (key, id) in [(&schema, id_1), (&other, id_3)] {
        assert_eq!(
            store
                .find_deployment_by_version_id(key, "v1")
                .await
                .unwrap(),
            Some(id)
        );
    }

    // An update drops the index entries that no longer hold
    let stored = store.get_deployment(&schema, &id_1).await.unwrap().unwrap();
    let updated = DeploymentRow::mock(id_1, "http://host:9080/b", None, &[("Greeter", 255)]);
    let mut txn = store.transaction();
    txn.put_deployment(&schema, Some(&stored), &updated)
        .unwrap();
    txn.delete_deployment(&schema, &v2).unwrap();
    txn.commit().await.unwrap();
    drop(txn);

    assert_eq!(
        store
            .find_deployment_by_version_id(&schema, "v1")
            .await
            .unwrap(),
        None
    );
    assert!(
        store
            .find_deployments_by_endpoint(&schema, &endpoint("http://host:9080/a"))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .get_deployment(&schema, &id_2)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .find_highest_service_revision(&schema, &greeter)
            .await
            .unwrap(),
        Some((255, id_1))
    );
    assert_eq!(
        store
            .find_highest_service_revision(&schema, &counter)
            .await
            .unwrap(),
        None
    );

    // If two deployments hold the same revision, the highest id wins
    let schema = SchemaKey::try_new("same-revision").unwrap();
    let mut txn = store.transaction();
    for id in [id_1, id_3, id_2] {
        let row = DeploymentRow::mock(id, "http://host:9080", None, &[("Greeter", 1)]);
        txn.put_deployment(&schema, None, &row).unwrap();
    }
    assert_eq!(
        txn.find_highest_service_revision(&schema, &greeter)
            .await
            .unwrap(),
        Some((1, id_3))
    );
}

async fn services(store: &mut PartitionStore) {
    let schema = SchemaKey::default();
    let greeter = ServiceName::new("Greeter");
    let deleted = ServiceRow {
        ty: ServiceType::VirtualObject,
        highest_revision: 4,
        latest_deployment: None,
    };

    let mut txn = store.transaction();
    txn.put_service(&schema, &greeter, &deleted).unwrap();
    // Without JSON schemas, there is nothing to store
    let id = DeploymentId::from_parts(1, 0);
    txn.put_deployment_json_schemas(&schema, &id, &DeploymentJsonSchemasRow::default())
        .unwrap();
    txn.commit().await.unwrap();
    drop(txn);

    assert_eq!(
        store.get_service(&schema, &greeter).await.unwrap().as_ref(),
        Some(&deleted)
    );
    assert_eq!(
        store.list_services(&schema).await.unwrap(),
        [(greeter, deleted)]
    );
    assert_eq!(
        store
            .get_deployment_json_schemas(&schema, &id)
            .await
            .unwrap(),
        None
    );
}

pub(crate) async fn run_tests(mut store: PartitionStore) {
    deployments_and_indexes(&mut store).await;
    services(&mut store).await;
}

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

use codederror::CodedError;
use tracing::warn;

use restate_core::ShutdownError;
use restate_core::io::{AdmissionClosed, IoTaskError};

use crate::CfName;

#[derive(Debug, Clone, thiserror::Error, CodedError)]
pub enum RocksError {
    #[error("db is read-only")]
    #[code(unknown)]
    ReadOnly,
    #[error("db is locked: {0}")]
    #[code(restate_errors::RT0005)]
    DbLocked(rocksdb::Error),
    #[error(transparent)]
    #[code(unknown)]
    Shutdown(#[from] ShutdownError),
    #[error(transparent)]
    #[code(unknown)]
    AdmissionClosed(#[from] AdmissionClosed),
    #[error("unknown column family: {0}")]
    #[code(unknown)]
    UnknownColumnFamily(CfName),
    #[error("already open")]
    #[code(unknown)]
    AlreadyOpen,
    #[error("database incarnation is not open")]
    #[code(unknown)]
    NotOpen,
    #[error("database is not tracked by this manager")]
    #[code(unknown)]
    NotRegistered,
    #[error("already exists")]
    #[code(unknown)]
    ColumnFamilyExists,
    #[error("invalid key range for partition")]
    #[code(unknown)]
    SnapshotKeyRangeMismatch,
    #[error("I/O error: {0}")]
    #[code(unknown)]
    Io(Arc<std::io::Error>),
    #[error("export column family returned an empty set of SST files")]
    #[code(unknown)]
    SnapshotEmpty,
    #[error("unsupported snapshot format: {0}")]
    #[code(unknown)]
    UnsupportedSnapshotFormat(&'static str),
    #[error(transparent)]
    #[code(unknown)]
    Other(#[from] rocksdb::Error),
}

/// A task that ended without delivering its result: its executor dropped it,
/// typically while shutting down, or it panicked. Reported as a shutdown, as
/// callers of background storage work have always done.
impl From<IoTaskError> for RocksError {
    fn from(_: IoTaskError) -> Self {
        RocksError::Shutdown(ShutdownError)
    }
}

impl From<std::io::Error> for RocksError {
    fn from(err: std::io::Error) -> Self {
        RocksError::Io(Arc::new(err))
    }
}

impl RocksError {
    pub(crate) fn from_rocksdb_error(err: rocksdb::Error) -> Self {
        let err_message = err.to_string();

        if err_message.starts_with("IO error: While lock file:")
            && err_message.ends_with("Resource temporarily unavailable")
        {
            Self::DbLocked(err)
        } else {
            if err_message.contains("Direct I/O is not supported") {
                warn!(
                    r#"""Direct I/O can be disabled by configuring rocksdb-disable-direct-io-for-reads,
                        rocksdb-disable-direct-io-for-flush-and-compactions and
                        rocksdb-disable-direct-io-for-compaction-reads. RocksDB is better run
                        with Direct I/O enabled, are you running on an encrypted fs?"""#
                );
            }
            Self::Other(err)
        }
    }
}

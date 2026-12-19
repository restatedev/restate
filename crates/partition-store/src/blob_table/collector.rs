// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Marks SST files dense in blob releases for compaction.
//!
//! Releasing a blob writes a ref count decrement as a merge operand. The payload is dropped only
//! when the operand meets the blob's stored value, usually in the bottommost level, and nothing
//! pushes a few decrements down there before periodic compaction does. This collector marks files
//! whose blob rows are mostly releases, so RocksDB compacts them into the next level, where they
//! are counted again, until the decrements meet their blobs.
//!
//! RocksDB ignores the mark on files in the last level with data, so the header-only rows the
//! merge leaves there still wait for periodic compaction to run the compaction filter on them.
//! Above that level, the compaction that moves them down filters them.

use std::ffi::{CStr, CString};
use std::num::NonZeroU64;

use bilrost::OwnedMessage;
use rocksdb::table_properties::{
    CollectorError, EntryType, TablePropertiesCollector, TablePropertiesCollectorContext,
    TablePropertiesCollectorFactory,
};

use restate_storage_api::blob_table::Header;
use restate_types::config::Configuration;

use crate::keys::KeyKind;

use super::{BlobHeader, HeaderUpdate};

/// Blob rows in the file, and the releases among them. Both are written for every file with blob
/// rows, so that the thresholds can be checked against the files on disk.
const ROWS_PROPERTY: &CStr = c"restate.blob.rows";
const RELEASES_PROPERTY: &CStr = c"restate.blob.releases";

pub(crate) struct BlobReleaseCollectorFactory;

impl TablePropertiesCollectorFactory for BlobReleaseCollectorFactory {
    type Collector = BlobReleaseCollector;

    fn create(&self, _context: TablePropertiesCollectorContext) -> Option<BlobReleaseCollector> {
        // Called for every new file, so configuration changes apply without reopening the database.
        let storage = &Configuration::pinned().worker.storage;
        Some(BlobReleaseCollector::new(
            storage.rocksdb_compact_on_blob_releases_count,
            storage.rocksdb_compact_on_blob_releases_percent,
        ))
    }

    fn name(&self) -> &CStr {
        c"BlobReleaseCollectorFactory"
    }
}

pub(crate) struct BlobReleaseCollector {
    /// Fewest releases that make a file worth compacting.
    min_releases: NonZeroU64,
    /// Releases among a file's blob rows that make it worth compacting, in percent.
    min_release_percent: u8,
    blob_rows: u64,
    releases: u64,
    properties: Vec<(CString, CString)>,
}

impl BlobReleaseCollector {
    fn new(min_releases: NonZeroU64, min_release_percent: u8) -> Self {
        Self {
            min_releases,
            min_release_percent,
            blob_rows: 0,
            releases: 0,
            properties: Vec::new(),
        }
    }

    /// A released blob: a decrement that is yet to meet its blob, or a blob that is only a header
    /// because its ref count reached zero. Malformed rows are left to the merge operator and the
    /// compaction filter to report.
    fn is_release(value: &[u8], entry_type: EntryType) -> bool {
        match entry_type {
            EntryType::EntryPut => {
                BlobHeader::decode(value).is_ok_and(|(header, _)| header.ref_count() == 0)
            }
            EntryType::EntryMerge => {
                HeaderUpdate::decode(value).is_ok_and(|update| update.may_release())
            }
            _ => false,
        }
    }
}

impl TablePropertiesCollector for BlobReleaseCollector {
    fn add_user_key(
        &mut self,
        key: &[u8],
        value: &[u8],
        entry_type: EntryType,
        _seq: u64,
        _file_size: u64,
    ) -> Result<(), CollectorError> {
        if !key.starts_with(KeyKind::Blob.as_bytes()) {
            return Ok(());
        }
        self.blob_rows += 1;
        if Self::is_release(value, entry_type) {
            self.releases += 1;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<impl IntoIterator<Item = &(CString, CString)>, CollectorError> {
        if self.blob_rows > 0 {
            for (name, count) in [
                (ROWS_PROPERTY, self.blob_rows),
                (RELEASES_PROPERTY, self.releases),
            ] {
                self.properties
                    .push((name.to_owned(), CString::new(count.to_string()).unwrap()));
            }
        }
        Ok(self.properties.iter())
    }

    fn get_readable_properties(&self) -> impl IntoIterator<Item = &(CString, CString)> {
        self.properties.iter()
    }

    fn name(&self) -> &CStr {
        c"BlobReleaseCollector"
    }

    fn need_compact(&self) -> bool {
        self.releases >= self.min_releases.get()
            && self.releases * 100 >= self.blob_rows * u64::from(self.min_release_percent)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bilrost::Message;
    use rocksdb::table_properties::TablePropertiesExt;
    use rocksdb::{DB, DBCompressionType, Options};

    use restate_types::blob::{BlobId, BlobKind};
    use restate_types::clock::RoughTimestamp;
    use restate_types::config::StorageOptions;

    use crate::blob_table::BlobKey;
    use crate::compaction_filter::PartitionCompactionFactory;
    use crate::keys::FixedLengthTableKey;

    use super::*;

    fn blob_key(n: u32) -> [u8; BlobKey::serialized_length_fixed()] {
        let mut remainder = [0; BlobId::REMAINDER_LEN];
        remainder[..4].copy_from_slice(&n.to_be_bytes());
        BlobKey {
            blob_id: BlobId::new(
                BlobKind::Journal,
                RoughTimestamp::RESTATE_EPOCH,
                8,
                remainder,
            ),
        }
        .to_bytes()
    }

    fn blob_value(ref_count: u64, payload: &[u8]) -> Vec<u8> {
        let mut value = Vec::new();
        BlobHeader::new(BlobKind::Journal, ref_count).encode(&mut value);
        value.extend_from_slice(payload);
        value
    }

    #[test]
    fn counts_releases_among_blob_rows() {
        let properties = |collector: &mut BlobReleaseCollector| -> Vec<_> {
            collector.finish().unwrap().into_iter().cloned().collect()
        };
        let min_releases = NonZeroU64::new(64).unwrap();
        let new_collector = || BlobReleaseCollector::new(min_releases, 50);
        let mut collector = new_collector();
        let mut add = |key: &[u8], value: &[u8], entry_type| {
            collector
                .add_user_key(key, value, entry_type, 0, 0)
                .unwrap();
            collector.need_compact()
        };
        let decrement = HeaderUpdate::decrement(1).encode_to_vec();
        let increment = HeaderUpdate::increment(1).encode_to_vec();
        let released = blob_value(0, b"");
        let live = blob_value(1, b"payload");

        for n in 0..min_releases.get() as u32 / 2 {
            add(&blob_key(n), &decrement, EntryType::EntryMerge);
            add(&blob_key(n), &increment, EntryType::EntryMerge);
            add(&blob_key(n + 1000), &released, EntryType::EntryPut);
            add(&blob_key(n + 2000), &live, EntryType::EntryPut);
            // malformed rows and other tables don't count
            add(&blob_key(n + 3000), b"", EntryType::EntryPut);
            add(b"zz", &released, EntryType::EntryPut);
        }
        // 64 of 160 blob rows are releases: enough of them, but not dense enough
        let mut marked = false;
        for n in 0..min_releases.get() as u32 / 2 {
            assert!(!marked, "marked below half");
            marked = add(&blob_key(n + 4000), &decrement, EntryType::EntryMerge);
        }
        // 96 of 192
        assert!(collector.need_compact());
        collector.min_release_percent = 51;
        assert!(!collector.need_compact(), "not dense enough");
        collector.min_release_percent = 50;
        collector.min_releases = NonZeroU64::new(97).unwrap();
        assert!(!collector.need_compact(), "too few releases");
        assert_eq!(
            properties(&mut collector),
            [
                (ROWS_PROPERTY.to_owned(), c"192".to_owned()),
                (RELEASES_PROPERTY.to_owned(), c"96".to_owned())
            ]
        );

        // Files with blob rows record them even without releases, files without don't.
        let mut collector = new_collector();
        collector
            .add_user_key(&blob_key(0), &live, EntryType::EntryPut, 0, 0)
            .unwrap();
        assert_eq!(
            properties(&mut collector),
            [
                (ROWS_PROPERTY.to_owned(), c"1".to_owned()),
                (RELEASES_PROPERTY.to_owned(), c"0".to_owned())
            ]
        );
        let mut collector = new_collector();
        collector
            .add_user_key(b"zz", &live, EntryType::EntryPut, 0, 0)
            .unwrap();
        assert!(properties(&mut collector).is_empty());
    }

    /// Decrements of blobs in the bottommost level reach them through background compactions
    /// alone, which drop the payloads. Without the collector, they wait in level 0.
    #[test]
    fn background_compactions_reclaim_released_payloads() {
        let directory = restate_test_util::tempdir().unwrap();
        let mut options = Options::default();
        options.create_if_missing(true);
        options.set_compression_type(DBCompressionType::None);
        options.set_merge_operator("blob", KeyKind::full_merge, KeyKind::partial_merge);
        options.set_compaction_filter_factory(PartitionCompactionFactory);
        options.add_table_properties_collector_factory(BlobReleaseCollectorFactory);
        let db = DB::open(&options, directory.path()).unwrap();
        let property = |name| db.property_int_value(name).unwrap().unwrap();

        // Blobs settle in the bottommost level, as old journals do.
        let min_releases = StorageOptions::default().rocksdb_compact_on_blob_releases_count;
        let blobs = 4 * min_releases.get() as u32;
        let payload = [7; 1024];
        for n in 0..blobs {
            db.put(blob_key(n), blob_value(1, &payload)).unwrap();
        }
        db.flush().unwrap();
        db.compact_range(None::<&[u8]>, None::<&[u8]>);
        assert_eq!(property("rocksdb.num-files-at-level6"), 1);

        // Purge three quarters of them.
        let decrement = HeaderUpdate::decrement(1).encode_to_vec();
        let released = 0..3 * blobs / 4;
        for n in released.clone() {
            db.merge(blob_key(n), &decrement).unwrap();
        }
        db.flush().unwrap();

        let live_bytes = u64::from(blobs - released.end) * payload.len() as u64;
        let reclaimed = || {
            property("rocksdb.num-files-at-level0") == 0
                && property("rocksdb.total-sst-files-size") < 2 * live_bytes
        };
        for _ in 0..100 {
            if reclaimed() {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(reclaimed(), "released payloads are dropped");
        assert!(
            released
                .clone()
                .all(|n| db.get(blob_key(n)).unwrap() == Some(blob_value(0, b"")))
        );
        for n in released.end..blobs {
            assert_eq!(db.get(blob_key(n)).unwrap(), Some(blob_value(1, &payload)));
        }
    }
}

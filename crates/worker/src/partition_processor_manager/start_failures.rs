// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;

use restate_types::identifiers::PartitionId;

/// For each partition, how often its processor failed in a row and why it failed the last
/// time. The manager starts a failed processor again, so without this a partition that can't
/// start looks like one that takes long to start.
#[derive(Debug, Default)]
pub(super) struct StartFailures(HashMap<PartitionId, (u32, String)>);

impl StartFailures {
    /// A processor of the partition ended, with `error` if it failed. `reached_log` says
    /// whether it had got as far as its log, which makes the failures before it history.
    pub fn processor_ended(
        &mut self,
        partition_id: PartitionId,
        reached_log: bool,
        error: Option<String>,
    ) {
        if reached_log {
            self.0.remove(&partition_id);
        }
        if let Some(error) = error {
            let (attempts, last_error) = self.0.entry(partition_id).or_default();
            *attempts += 1;
            *last_error = error;
        }
    }

    /// The node doesn't run the partition any more.
    pub fn forget(&mut self, partition_id: PartitionId) {
        self.0.remove(&partition_id);
    }

    pub fn get(&self, partition_id: PartitionId) -> Option<(u32, &str)> {
        self.0
            .get(&partition_id)
            .map(|(attempts, last_error)| (*attempts, last_error.as_str()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_the_failures_in_a_row() {
        let partition = PartitionId::from(1);
        let mut failures = StartFailures::default();
        assert_eq!(failures.get(partition), None);

        failures.processor_ended(partition, false, Some("no snapshot".to_owned()));
        failures.processor_ended(partition, false, Some("still no snapshot".to_owned()));
        assert_eq!(failures.get(partition), Some((2, "still no snapshot")));
        assert_eq!(failures.get(PartitionId::from(2)), None);

        // a processor that is stopped while it starts doesn't change the count
        failures.processor_ended(partition, false, None);
        assert_eq!(failures.get(partition), Some((2, "still no snapshot")));

        // one that reached its log ends the row, whether it fails later or not
        failures.processor_ended(partition, true, Some("log gone".to_owned()));
        assert_eq!(failures.get(partition), Some((1, "log gone")));
        failures.processor_ended(partition, true, None);
        assert_eq!(failures.get(partition), None);

        failures.processor_ended(partition, false, Some("no snapshot".to_owned()));
        failures.forget(partition);
        assert_eq!(failures.get(partition), None);
    }
}

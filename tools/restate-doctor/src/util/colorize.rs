// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Colorized hex display for partition-store keys.
//!
//! This module provides utilities to display key bytes with color-coding
//! to help visualize the key structure. Each part of the key is colored
//! differently to make it easier to understand the byte layout.

use std::fmt::Write;

use crossterm::style::{Color, Stylize};

use restate_cli_util::CliContext;
use restate_partition_store::keys::{IndexKeyPrefix, KeyKind};
use restate_types::blob::BlobKind;

use super::HEX_CHARS;

/// Color scheme for different key segments.
/// Uses distinct colors that work well on both light and dark terminals.
#[derive(Debug, Clone, Copy)]
pub enum KeySegment {
    /// KeyKind prefix (2 bytes) - always first
    Kind,
    /// Partition key or physical partition id
    Partition,
    /// Fixed-size fields like InvocationUuid (16 bytes), u32, u64
    FixedField,
    /// Variable-length fields (service_name, service_key, etc.)
    VariableField,
    /// Length prefix for variable-length fields
    LengthPrefix,
}

impl KeySegment {
    fn color(self) -> Color {
        match self {
            KeySegment::Kind => Color::Cyan,
            KeySegment::Partition => Color::Yellow,
            KeySegment::FixedField => Color::Green,
            KeySegment::VariableField => Color::Magenta,
            KeySegment::LengthPrefix => Color::DarkGrey,
        }
    }
}

/// A segment of bytes with its semantic meaning
#[derive(Debug)]
struct Segment {
    kind: KeySegment,
    start: usize,
    len: usize,
    /// Label for future debugging/verbose output (currently unused)
    #[allow(dead_code)]
    label: &'static str,
}

/// Build segments for a key based on its KeyKind.
/// Returns the list of segments describing the key structure.
fn build_segments(key: &[u8]) -> Vec<Segment> {
    let mut segments = Vec::new();

    if key.len() < 2 {
        return segments;
    }

    // KeyKind is always first 2 bytes
    segments.push(Segment {
        kind: KeySegment::Kind,
        start: 0,
        len: 2,
        label: "kind",
    });

    let key_kind = match KeyKind::from_bytes(key[..2].try_into().unwrap()) {
        Some(k) => k,
        None => return segments, // Unknown key type, only show kind
    };

    if key_kind == KeyKind::Blob {
        // BlobId is not prefixed by the partition key: blob_kind(1) + second(4) + partition_key(8)
        // + remainder(14). Journal blobs split the remainder into fingerprint(8) + entry_index(4)
        // + lsn_low(2).
        let mut pos = 2;
        let is_journal = key.get(pos) == Some(&(BlobKind::Journal as u8));
        let remainder: &[_] = if is_journal {
            &[
                (8, KeySegment::FixedField, "fingerprint"),
                (4, KeySegment::FixedField, "entry_index"),
                (2, KeySegment::FixedField, "lsn_low"),
            ]
        } else {
            &[(14, KeySegment::FixedField, "remainder")]
        };
        let fields = [
            (1, KeySegment::FixedField, "blob_kind"),
            (4, KeySegment::FixedField, "second"),
            (8, KeySegment::Partition, "partition_key"),
        ];
        for &(len, kind, label) in fields.iter().chain(remainder) {
            if pos + len > key.len() {
                break;
            }
            segments.push(Segment {
                kind,
                start: pos,
                len,
                label,
            });
            pos += len;
        }
        return segments;
    }

    if key_kind == KeyKind::Stats {
        build_stats_segments(key, &mut segments);
        return segments;
    }
    #[allow(deprecated)]
    if key_kind == KeyKind::LegacyStats {
        return segments;
    }

    if key_kind == KeyKind::SecondaryIndex {
        build_secondary_index_segments(key, &mut segments);
        return segments;
    }

    if key_kind == KeyKind::Registry {
        build_registry_segments(key, &mut segments);
        return segments;
    }

    if key.len() < 10 {
        return segments;
    }

    // Partition key/id is always next 8 bytes
    segments.push(Segment {
        kind: KeySegment::Partition,
        start: 2,
        len: 8,
        label: "partition",
    });

    // Now handle table-specific fields starting at byte 10
    let remaining = key.len() - 10;
    if remaining == 0 {
        return segments;
    }

    match key_kind {
        // Fixed-size keys after partition
        #[allow(deprecated)]
        KeyKind::InvocationStatus | KeyKind::InvocationStatusV1 => {
            // InvocationUuid (16 bytes)
            if remaining >= 16 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 10,
                    len: 16,
                    label: "invocation_uuid",
                });
            }
        }
        KeyKind::Journal | KeyKind::JournalV2 => {
            // InvocationUuid (16 bytes) + journal_index (4 bytes)
            if remaining >= 16 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 10,
                    len: 16,
                    label: "invocation_uuid",
                });
            }
            if remaining >= 20 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 26,
                    len: 4,
                    label: "index",
                });
            }
        }
        KeyKind::JournalV2CompletionIdToCommandIndex => {
            // InvocationUuid (16 bytes) + completion_id (4 bytes)
            if remaining >= 16 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 10,
                    len: 16,
                    label: "invocation_uuid",
                });
            }
            if remaining >= 20 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 26,
                    len: 4,
                    label: "completion_id",
                });
            }
        }
        KeyKind::JournalEvent => {
            // InvocationUuid (16 bytes) + event_index (4 bytes)
            if remaining >= 16 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 10,
                    len: 16,
                    label: "invocation_uuid",
                });
            }
            if remaining >= 20 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 26,
                    len: 4,
                    label: "event_index",
                });
            }
        }
        KeyKind::Outbox => {
            // message_index (8 bytes)
            if remaining >= 8 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 10,
                    len: 8,
                    label: "message_index",
                });
            }
        }
        KeyKind::Fsm => {
            // state_id (8 bytes)
            if remaining >= 8 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 10,
                    len: 8,
                    label: "state_id",
                });
            }
        }
        KeyKind::Timers => {
            // timestamp (8 bytes) + timer_kind (variable)
            if remaining >= 8 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 10,
                    len: 8,
                    label: "timestamp",
                });
            }
            if remaining > 8 {
                // Rest is timer kind (discriminant + payload)
                segments.push(Segment {
                    kind: KeySegment::VariableField,
                    start: 18,
                    len: remaining - 8,
                    label: "timer_kind",
                });
            }
        }
        KeyKind::VQueueMeta | KeyKind::VQueueActive => {
            // parent (4 bytes) + instance (4 bytes)
            if remaining >= 4 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 10,
                    len: 4,
                    label: "parent",
                });
            }
            if remaining >= 8 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 14,
                    len: 4,
                    label: "instance",
                });
            }
        }
        KeyKind::VQueueInboxStage
        | KeyKind::VQueueRunningStage
        | KeyKind::VQueueSuspendedStage
        | KeyKind::VQueuePausedStage
        | KeyKind::VQueueFinishedStage => {
            // VQueueId tail (len(1) + digest(16)) + EntryKey(has_lock(1) + run_at(8) + seq(8) + kind(1) + id(16))
            let mut pos = 10;
            let fields = [
                (1, "qid_len"),
                (16, "qid_digest"),
                (1, "has_lock"),
                (8, "run_at"),
                (8, "seq"),
                (1, "entry_kind"),
                (16, "entry_id"),
            ];
            for (len, label) in fields {
                if pos + len <= key.len() {
                    segments.push(Segment {
                        kind: KeySegment::FixedField,
                        start: pos,
                        len,
                        label,
                    });
                    pos += len;
                } else {
                    break;
                }
            }
        }
        KeyKind::VQueueEntryStatus => {
            // kind (1 byte) + id (16 bytes)
            if remaining >= 1 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 10,
                    len: 1,
                    label: "entry_kind",
                });
            }
            if remaining >= 17 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 11,
                    len: 16,
                    label: "entry_id",
                });
            }
        }
        KeyKind::VQueueInput => {
            // parent(4) + instance(4) + kind(1) + id(16) + index(4)
            let mut pos = 10;
            let fields = [
                (4, "parent"),
                (4, "instance"),
                (1, "entry_kind"),
                (16, "entry_id"),
                (4, "index"),
            ];
            for (len, label) in fields {
                if pos + len <= key.len() {
                    segments.push(Segment {
                        kind: KeySegment::FixedField,
                        start: pos,
                        len,
                        label,
                    });
                    pos += len;
                } else {
                    break;
                }
            }
        }
        // Variable-length key types - parse varint-prefixed fields
        KeyKind::State => {
            // service_name (var) + service_key (var) + state_key (var)
            parse_variable_fields(
                &key[10..],
                &mut segments,
                &["service_name", "service_key", "state_key"],
            );
        }
        KeyKind::ScopedState => {
            // scope (var) + service_name (var) + service_key (var) + state_key (var)
            parse_variable_fields(
                &key[10..],
                &mut segments,
                &["scope", "service_name", "service_key", "state_key"],
            );
        }
        KeyKind::ServiceStatus => {
            // service_name (var) + service_key (var)
            parse_variable_fields(&key[10..], &mut segments, &["service_name", "service_key"]);
        }
        KeyKind::Inbox => {
            // service_name (var) + service_key (var) + sequence_number (8)
            let var_end =
                parse_variable_fields(&key[10..], &mut segments, &["service_name", "service_key"]);
            if var_end > 0 && 10 + var_end + 8 <= key.len() {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 10 + var_end,
                    len: 8,
                    label: "sequence",
                });
            }
        }
        KeyKind::Promise => {
            // service_name (var) + service_key (var) + key (var)
            parse_variable_fields(
                &key[10..],
                &mut segments,
                &["service_name", "service_key", "promise_key"],
            );
        }
        KeyKind::ScopedPromise => {
            // scope (var) + service_name (var) + service_key (var) + key (var)
            parse_variable_fields(
                &key[10..],
                &mut segments,
                &["scope", "service_name", "service_key", "promise_key"],
            );
        }
        #[allow(deprecated)]
        KeyKind::Idempotency => {
            // service_name (var) + service_key (var) + service_handler (var) + idempotency_key (var)
            parse_variable_fields(
                &key[10..],
                &mut segments,
                &["service_name", "service_key", "handler", "idempotency_key"],
            );
        }
        KeyKind::Deduplication => {
            // producer_id - discriminant byte + payload
            if remaining >= 1 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 10,
                    len: 1,
                    label: "producer_kind",
                });
                // Rest is producer payload
                if remaining > 1 {
                    segments.push(Segment {
                        kind: KeySegment::VariableField,
                        start: 11,
                        len: remaining - 1,
                        label: "producer_id",
                    });
                }
            }
        }
        KeyKind::SchemaHead => {
            parse_variable_fields(&key[10..], &mut segments, &["schema"]);
        }
        KeyKind::SchemaService => {
            parse_variable_fields(&key[10..], &mut segments, &["schema", "service_name"]);
        }
        KeyKind::SchemaVersionIdIndex => {
            parse_variable_fields(&key[10..], &mut segments, &["schema", "version_id"]);
        }
        KeyKind::SchemaDeployment
        | KeyKind::SchemaDeploymentJsonSchemas
        | KeyKind::SchemaEndpointIndex
        | KeyKind::SchemaServiceRevisionIndex => {
            // variable fields, then an optional revision (4 bytes) and the deployment id (16 bytes)
            let (labels, revision_len): (&[&'static str], usize) = match key_kind {
                KeyKind::SchemaEndpointIndex => (&["schema", "endpoint"], 0),
                KeyKind::SchemaServiceRevisionIndex => (&["schema", "service_name"], 4),
                _ => (&["schema"], 0),
            };
            let mut pos = 10 + parse_variable_fields(&key[10..], &mut segments, labels);
            for (len, label) in [(revision_len, "revision"), (16, "deployment_id")] {
                if len > 0 && key.len() >= pos + len {
                    segments.push(Segment {
                        kind: KeySegment::FixedField,
                        start: pos,
                        len,
                        label,
                    });
                    pos += len;
                }
            }
        }
        // Handled above, blob keys are not prefixed by the partition key
        KeyKind::Blob => {}
        KeyKind::JournalV2NotificationIdToNotificationIndex => {
            // InvocationUuid (16 bytes) + notification_id (var)
            if remaining >= 16 {
                segments.push(Segment {
                    kind: KeySegment::FixedField,
                    start: 10,
                    len: 16,
                    label: "invocation_uuid",
                });
            }
            if remaining > 16 {
                parse_variable_fields(&key[26..], &mut segments, &["notification_id"]);
            }
        }
        KeyKind::Lock => {
            // Optional scope prefix ('s' or 'u'), then lock_name as "service_name/lock_key"
            let scope_len_size = std::mem::size_of::<u32>();
            let mut pos = 10;

            // Scope kind marker
            segments.push(Segment {
                kind: KeySegment::FixedField,
                start: pos,
                len: 1,
                label: "scope_kind",
            });

            let Some(&scope_kind) = key.get(pos) else {
                return segments;
            };
            pos += 1;

            if scope_kind == b's' {
                // Scoped lock: 4-byte scope length + scope bytes
                let len_bytes = key.len().saturating_sub(pos).min(scope_len_size);
                if len_bytes > 0 {
                    segments.push(Segment {
                        kind: KeySegment::LengthPrefix,
                        start: pos,
                        len: len_bytes,
                        label: "scope_len",
                    });
                }

                if key.len() < pos + scope_len_size {
                    return segments;
                }

                let Ok(scope_len_bytes) = key[pos..pos + scope_len_size].try_into() else {
                    return segments;
                };
                let scope_len = u32::from_be_bytes(scope_len_bytes) as usize;
                pos += scope_len_size;

                let available_scope = key.len().saturating_sub(pos);
                let scope_len = scope_len.min(available_scope);
                if scope_len > 0 {
                    segments.push(Segment {
                        kind: KeySegment::VariableField,
                        start: pos,
                        len: scope_len,
                        label: "scope",
                    });
                    pos += scope_len;
                }
            }

            // Remaining bytes encode lock name: "service_name/lock_key"
            if pos < key.len() {
                let lock_name = &key[pos..];
                if let Some(slash_pos) = lock_name.iter().position(|b| *b == b'/') {
                    if slash_pos > 0 {
                        segments.push(Segment {
                            kind: KeySegment::VariableField,
                            start: pos,
                            len: slash_pos,
                            label: "service_name",
                        });
                    }

                    segments.push(Segment {
                        kind: KeySegment::FixedField,
                        start: pos + slash_pos,
                        len: 1,
                        label: "separator",
                    });

                    let key_start = pos + slash_pos + 1;
                    if key_start < key.len() {
                        segments.push(Segment {
                            kind: KeySegment::VariableField,
                            start: key_start,
                            len: key.len() - key_start,
                            label: "lock_key",
                        });
                    }
                } else {
                    segments.push(Segment {
                        kind: KeySegment::VariableField,
                        start: pos,
                        len: key.len() - pos,
                        label: "lock_name",
                    });
                }
            }
        }
        #[allow(deprecated)]
        KeyKind::Stats | KeyKind::LegacyStats | KeyKind::SecondaryIndex | KeyKind::Registry => {
            unreachable!("handled before the standard partition header")
        }
    }

    segments
}

fn build_secondary_index_segments(key: &[u8], segments: &mut Vec<Segment>) {
    let fields = [
        (KeySegment::FixedField, 2, "partition_padding"),
        (KeySegment::Partition, 2, "partition"),
        (KeySegment::FixedField, 4, "index_id"),
    ];
    let mut start = KeyKind::SERIALIZED_LENGTH;
    for (kind, len, label) in fields {
        if start >= key.len() {
            return;
        }
        segments.push(Segment {
            kind,
            start,
            len: len.min(key.len() - start),
            label,
        });
        start += len;
    }
    if key.len() > IndexKeyPrefix::SERIALIZED_LENGTH {
        segments.push(Segment {
            kind: KeySegment::VariableField,
            start: IndexKeyPrefix::SERIALIZED_LENGTH,
            len: key.len() - IndexKeyPrefix::SERIALIZED_LENGTH,
            label: "index_key",
        });
    }
}

/// A registry record's key: `rg | padding | partition | record kind | ID`.
fn build_registry_segments(key: &[u8], segments: &mut Vec<Segment>) {
    let fields = [
        (KeySegment::FixedField, 2, "partition_padding"),
        (KeySegment::Partition, 2, "partition"),
        (KeySegment::FixedField, 1, "record"),
        (KeySegment::FixedField, 8, "id"),
    ];
    let mut start = KeyKind::SERIALIZED_LENGTH;
    for (kind, len, label) in fields {
        if start >= key.len() {
            return;
        }
        segments.push(Segment {
            kind,
            start,
            len: len.min(key.len() - start),
            label,
        });
        start += len;
    }
}

fn build_stats_segments(key: &[u8], segments: &mut Vec<Segment>) {
    let fields = [
        (KeySegment::FixedField, 2, "partition_padding"),
        (KeySegment::Partition, 2, "partition"),
        (KeySegment::FixedField, 4, "index_id"),
        (KeySegment::FixedField, 1, "stat_kind"),
    ];
    let mut start = KeyKind::SERIALIZED_LENGTH;
    for (kind, len, label) in fields {
        if start >= key.len() {
            return;
        }
        segments.push(Segment {
            kind,
            start,
            len: len.min(key.len() - start),
            label,
        });
        start += len;
    }
    if key.len() > start {
        segments.push(Segment {
            kind: KeySegment::VariableField,
            start,
            len: key.len() - start,
            label: "stat_key",
        });
    }
}

/// Parse varint-prefixed variable-length fields.
/// Returns the total bytes consumed for all fields.
fn parse_variable_fields(
    data: &[u8],
    segments: &mut Vec<Segment>,
    labels: &[&'static str],
) -> usize {
    let base_offset = segments.iter().map(|s| s.start + s.len).max().unwrap_or(0);
    let mut pos = 0;

    for &label in labels {
        if pos >= data.len() {
            break;
        }

        // Decode varint length
        let (len, varint_bytes) = match decode_varint(&data[pos..]) {
            Some(v) => v,
            None => break,
        };

        // Add length prefix segment
        if varint_bytes > 0 {
            segments.push(Segment {
                kind: KeySegment::LengthPrefix,
                start: base_offset + pos,
                len: varint_bytes,
                label: "len",
            });
        }
        pos += varint_bytes;

        // Add the actual field data
        let field_len = len.min(data.len() - pos);
        if field_len > 0 {
            segments.push(Segment {
                kind: KeySegment::VariableField,
                start: base_offset + pos,
                len: field_len,
                label,
            });
        }
        pos += field_len;
    }

    pos
}

/// Decode a protobuf-style varint. Returns (value, bytes_consumed).
fn decode_varint(data: &[u8]) -> Option<(usize, usize)> {
    let mut result: usize = 0;
    let mut shift = 0;

    for (i, &byte) in data.iter().enumerate() {
        if i >= 10 {
            // Varint too long
            return None;
        }
        result |= ((byte & 0x7f) as usize) << shift;
        if byte & 0x80 == 0 {
            return Some((result, i + 1));
        }
        shift += 7;
    }
    None
}

/// Format bytes as colorized hex string for terminal display.
///
/// Each segment of the key is colored differently to help visualize
/// the key structure:
/// - Cyan: KeyKind prefix (2 bytes)
/// - Yellow: Partition key/id
/// - Green: Fixed-size fields (uuids, indices, etc.)
/// - Magenta: Variable-length field data
/// - Grey: Length prefixes for variable fields
pub fn colorize_key_hex(key: &[u8]) -> String {
    let colors_enabled = CliContext::get().colors_enabled();
    let segments = build_segments(key);

    if !colors_enabled || segments.is_empty() {
        return hex_encode_plain(key);
    }

    let mut result = String::with_capacity(key.len() * 3);
    let mut pos = 0;

    for seg in &segments {
        // Fill gap with uncolored hex (shouldn't happen normally)
        while pos < seg.start && pos < key.len() {
            write_hex_byte(&mut result, key[pos]);
            pos += 1;
        }

        // Write colored segment
        let end = (seg.start + seg.len).min(key.len());
        if pos < end {
            let hex_part = hex_encode_plain(&key[pos..end]);
            let colored = hex_part.with(seg.kind.color());
            let _ = write!(result, "{}", colored);
            pos = end;
        }
    }

    // Handle any remaining bytes (shouldn't happen if segments cover the key)
    while pos < key.len() {
        write_hex_byte(&mut result, key[pos]);
        pos += 1;
    }

    result
}

/// Generate a legend for the key colors
pub fn color_legend() -> String {
    let colors_enabled = CliContext::get().colors_enabled();
    if !colors_enabled {
        return String::from("[colors disabled]");
    }

    format!(
        "{} {} {} {} {}",
        "kind".with(KeySegment::Kind.color()),
        "partition".with(KeySegment::Partition.color()),
        "fixed".with(KeySegment::FixedField.color()),
        "variable".with(KeySegment::VariableField.color()),
        "len".with(KeySegment::LengthPrefix.color()),
    )
}

fn hex_encode_plain(bytes: &[u8]) -> String {
    let mut result = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        result.push(HEX_CHARS[(b >> 4) as usize] as char);
        result.push(HEX_CHARS[(b & 0xf) as usize] as char);
    }
    result
}

fn write_hex_byte(result: &mut String, byte: u8) {
    result.push(HEX_CHARS[(byte >> 4) as usize] as char);
    result.push(HEX_CHARS[(byte & 0xf) as usize] as char);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_varint() {
        // Single byte values
        assert_eq!(super::decode_varint(&[0x00]), Some((0, 1)));
        assert_eq!(super::decode_varint(&[0x01]), Some((1, 1)));
        assert_eq!(super::decode_varint(&[0x7f]), Some((127, 1)));

        // Two byte values
        assert_eq!(super::decode_varint(&[0x80, 0x01]), Some((128, 2)));
        assert_eq!(super::decode_varint(&[0xff, 0x01]), Some((255, 2)));

        // Empty input
        assert_eq!(super::decode_varint(&[]), None);
    }

    #[test]
    fn hex_encode_plain() {
        assert_eq!(super::hex_encode_plain(&[]), "");
        assert_eq!(super::hex_encode_plain(&[0x00]), "00");
        assert_eq!(super::hex_encode_plain(&[0xab, 0xcd]), "abcd");
        assert_eq!(super::hex_encode_plain(&[0x73, 0x74]), "7374"); // "st" for State
    }

    #[test]
    fn build_segments_for_lock_key() {
        let mut key = Vec::new();
        key.extend_from_slice(restate_partition_store::keys::KeyKind::Lock.as_bytes());
        key.extend_from_slice(&1u64.to_be_bytes());
        key.push(b's');
        key.extend_from_slice(&(5u32).to_be_bytes());
        key.extend_from_slice(b"scope");
        key.extend_from_slice(b"service/my-lock");

        let segments = build_segments(&key);
        let labels: Vec<&str> = segments.iter().map(|s| s.label).collect();

        assert!(labels.contains(&"scope_kind"));
        assert!(labels.contains(&"scope_len"));
        assert!(labels.contains(&"scope"));
        assert!(labels.contains(&"service_name"));
        assert!(labels.contains(&"lock_key"));
    }

    #[test]
    fn build_segments_for_blob_key() {
        use restate_types::blob::BlobId;
        use restate_types::clock::RoughTimestamp;
        use restate_types::identifiers::{BaseEntryId, InvocationId, InvocationUuid};
        use restate_types::logs::Lsn;
        use restate_types::time::MillisSinceEpoch;
        use restate_types::vqueues::Seq;

        let blob_key = |id: BlobId| [&KeyKind::Blob.as_bytes()[..], id.as_bytes()].concat();
        let fields = |key: &[u8]| {
            build_segments(key)
                .iter()
                .map(|s| (s.label, s.start, s.len))
                .collect::<Vec<_>>()
        };

        let invocation_id = InvocationId::from_parts(42, InvocationUuid::from_u128(1));
        let journal = BlobId::for_journal_entry(
            &BaseEntryId::from(&invocation_id).canonicalize(Seq::new(7)),
            3,
            MillisSinceEpoch::now(),
            Lsn::new(9),
        );
        let key = blob_key(journal);
        assert_eq!(
            fields(&key),
            [
                ("kind", 0, 2),
                ("blob_kind", 2, 1),
                ("second", 3, 4),
                ("partition_key", 7, 8),
                ("fingerprint", 15, 8),
                ("entry_index", 23, 4),
                ("lsn_low", 27, 2),
            ]
        );
        assert_eq!(key.len(), 29);
        assert_eq!(key[7..15], 42u64.to_be_bytes());
        assert_eq!(key[23..27], 3u32.to_be_bytes());
        assert_eq!(key[27..29], 9u16.to_be_bytes());
        assert!(matches!(
            build_segments(&key)[3].kind,
            KeySegment::Partition
        ));

        // The remainder of other kinds is opaque
        let state = BlobId::new(
            BlobKind::State,
            RoughTimestamp::RESTATE_EPOCH,
            42,
            [0xab; 14],
        );
        assert_eq!(fields(&blob_key(state))[4..], [("remainder", 15, 14)]);
    }

    #[test]
    fn build_segments_for_stat_key() {
        let key: &[u8] = b"zR\x00\x00\x00\x07\x00\x01\x11\x70\x03payload";

        let segments = build_segments(key);
        let fields: Vec<(&str, usize, usize)> = segments
            .iter()
            .map(|segment| (segment.label, segment.start, segment.len))
            .collect();
        assert_eq!(
            fields,
            vec![
                ("kind", 0, 2),
                ("partition_padding", 2, 2),
                ("partition", 4, 2),
                ("index_id", 6, 4),
                ("stat_kind", 10, 1),
                ("stat_key", 11, 7),
            ]
        );
    }

    #[test]
    fn build_segments_for_secondary_index_key() {
        let key: &[u8] = b"xI\x00\x00\x00\x07\x00\x00\x00\x01payload";
        let segments = build_segments(key);
        let fields: Vec<_> = segments
            .iter()
            .map(|segment| (segment.label, segment.start, segment.len))
            .collect();
        assert_eq!(
            fields,
            vec![
                ("kind", 0, 2),
                ("partition_padding", 2, 2),
                ("partition", 4, 2),
                ("index_id", 6, 4),
                ("index_key", 10, 7),
            ]
        );
        for len in 0..key.len() {
            for segment in build_segments(&key[..len]) {
                assert!(segment.start + segment.len <= len);
            }
        }
    }
}

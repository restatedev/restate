// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod bilrost_as;
pub mod bilrost_encodings;
mod common;

pub use bilrost_as::BilrostAsAdaptor;
pub use bilrost_encodings::{Arced, ArcedSlice, RestateEncoding};
pub use common::U128;
pub use restate_encoding_derive::{BilrostAs, BilrostNewType, NetSerde};

#[cfg(test)]
mod test {
    use bilrost::{Message, OwnedMessage};
    use restate_encoding_derive::BilrostNewType;

    #[derive(BilrostNewType)]
    struct MyId(u64);

    #[derive(bilrost::Message)]
    struct Nested {
        id: MyId,
    }

    #[derive(bilrost::Message)]
    struct Flattened {
        id: u64,
    }

    #[test]
    fn new_type() {
        let x = Nested { id: MyId(10) };

        let bytes = x.encode_to_bytes();

        let y = Flattened::decode(bytes).expect("decodes");

        assert_eq!(x.id.0, y.id);
    }

    #[test]
    fn generic_new_type() {
        #[derive(Debug, PartialEq, BilrostNewType)]
        struct GenericId<B = u64>(B)
        where
            B: Copy;

        #[derive(Debug, PartialEq, bilrost::Message)]
        struct Wrapped {
            id: GenericId,
            optional: Option<GenericId<u32>>,
            #[bilrost(encoding(packed))]
            ids: Vec<GenericId<u32>>,
        }

        #[derive(Debug, PartialEq, bilrost::Message)]
        struct Raw {
            id: u64,
            optional: Option<u32>,
            #[bilrost(encoding(packed))]
            ids: Vec<u32>,
        }

        for id in [0, 1, 127, 128, u64::MAX] {
            let raw = Raw {
                id,
                optional: Some(0),
                ids: vec![0, 1, u32::MAX],
            };
            let wrapped = Wrapped {
                id: GenericId(id),
                optional: raw.optional.map(GenericId),
                ids: raw.ids.iter().copied().map(GenericId).collect(),
            };
            let bytes = raw.encode_to_bytes();

            assert_eq!(wrapped.encode_to_bytes(), bytes);
            assert_eq!(wrapped.encoded_len(), bytes.len());
            assert_eq!(wrapped.encode_fast().into_vec(), bytes);
            assert_eq!(Wrapped::decode(bytes).unwrap(), wrapped);
            assert_eq!(Raw::decode(wrapped.encode_to_bytes()).unwrap(), raw);
        }

        let empty = Wrapped::decode(&[][..]).unwrap();
        assert_eq!(empty.id.0, 0);
        assert_eq!(empty.optional, None);
        assert!(empty.ids.is_empty());
        assert!(empty.encode_to_bytes().is_empty());
    }
}

// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use serde_with::{DeserializeAs, SerializeAs};

/// SerializeAs/DeserializeAs for bytes that are meant to be read by people: `{"text": ..}` when
/// they are valid UTF-8, `{"base64": ..}` otherwise.
/// Use it with `#[serde(with = "serde_with::As::<TextOrBase64>")]`.
pub struct TextOrBase64;

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Ser<'a> {
    Text(&'a str),
    Base64(String),
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum De {
    Text(String),
    Base64(String),
}

impl<T: AsRef<[u8]>> SerializeAs<T> for TextOrBase64 {
    fn serialize_as<S>(source: &T, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let bytes = source.as_ref();
        match std::str::from_utf8(bytes) {
            Ok(text) => Ser::Text(text),
            Err(_) => Ser::Base64(STANDARD.encode(bytes)),
        }
        .serialize(serializer)
    }
}

impl<'de, T: From<Vec<u8>>> DeserializeAs<'de, T> for TextOrBase64 {
    fn deserialize_as<D>(deserializer: D) -> Result<T, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        match De::deserialize(deserializer)? {
            De::Text(text) => Ok(T::from(text.into_bytes())),
            De::Base64(encoded) => STANDARD
                .decode(encoded)
                .map(T::from)
                .map_err(serde::de::Error::custom),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::json;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Wrapper(#[serde(with = "serde_with::As::<TextOrBase64>")] Vec<u8>);

    #[test]
    fn text_when_utf8_base64_otherwise() {
        for (bytes, expected) in [
            (b"{\"a\":1}".to_vec(), json!({"text": "{\"a\":1}"})),
            (vec![], json!({"text": ""})),
            (vec![0xff, 0x00, 0x01], json!({"base64": "/wAB"})),
        ] {
            let value = serde_json::to_value(Wrapper(bytes.clone())).unwrap();
            assert_eq!(value, expected);
            assert_eq!(
                serde_json::from_value::<Wrapper>(value).unwrap(),
                Wrapper(bytes)
            );
        }
        assert!(serde_json::from_value::<Wrapper>(json!({"base64": "not base64!"})).is_err());
    }
}

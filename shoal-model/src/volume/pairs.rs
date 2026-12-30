//! A map written as a list of pairs, so its keys survive a JSON file whatever their type
//!
//! An internally tagged event buffers what it holds before it is read, and a buffered map key is a
//! string no id reads back from; every map a message carries is written as pairs instead, as the
//! stripe model's missed record is.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Write the map as its pairs, in key order
///
/// # Arguments
///
/// * `map` - The map
/// * `serializer` - Where it goes
pub fn serialize<S, K, V>(map: &BTreeMap<K, V>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
    K: Serialize,
    V: Serialize,
{
    serializer.collect_seq(map.iter())
}

/// Read the map back from its pairs
///
/// # Arguments
///
/// * `deserializer` - Where it comes from
pub fn deserialize<'de, D, K, V>(deserializer: D) -> Result<BTreeMap<K, V>, D::Error>
where
    D: Deserializer<'de>,
    K: Deserialize<'de> + Ord,
    V: Deserialize<'de>,
{
    let pairs: Vec<(K, V)> = Vec::deserialize(deserializer)?;
    Ok(pairs.into_iter().collect())
}

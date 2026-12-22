//! The `serde_yaml` backend: everything that knows about `serde_yaml::Value`.
use std::sync::Arc;

use serde::de::DeserializeOwned;

use crate::Step;

pub type Value = serde_yaml::Value;

pub(crate) fn field<'a>(node: &'a Value, f: &str) -> Option<&'a Value> {
    node.as_mapping()?.get(f)
}

pub(crate) fn field_mut<'a>(node: &'a mut Value, f: &str) -> Option<&'a mut Value> {
    node.as_mapping_mut()?.get_mut(f)
}

/// Like `field_mut`, but adds `f` (as `null`) if it is missing.
/// A `null` node is turned into an empty mapping first. Any other non-mapping gives `None`.
pub(crate) fn field_or_insert_mut<'a>(node: &'a mut Value, f: &str) -> Option<&'a mut Value> {
    if node.is_null() {
        *node = Value::Mapping(serde_yaml::Mapping::new());
    }
    Some(
        node.as_mapping_mut()?
            .entry(Value::from(f))
            .or_insert(Value::Null),
    )
}

pub(crate) fn index(node: &Value, idx: usize) -> Option<&Value> {
    node.as_sequence()?.get(idx)
}

pub(crate) fn index_mut(node: &mut Value, idx: usize) -> Option<&mut Value> {
    node.as_sequence_mut()?.get_mut(idx)
}

/// The keys of a mapping that are strings, and thus reachable by a query.
pub(crate) fn string_keys(node: &Value) -> Option<Vec<String>> {
    let m = node.as_mapping()?;
    Some(
        m.keys()
            .filter_map(|k| k.as_str().map(str::to_string))
            .collect(),
    )
}

pub(crate) fn sequence_len(node: &Value) -> Option<usize> {
    node.as_sequence().map(Vec::len)
}

fn deserialize<D: DeserializeOwned>(value: &Value) -> Option<D> {
    serde_yaml::from_value(value.clone()).ok()
}

impl Step {
    pub fn filter<D: DeserializeOwned, F: Fn(D) -> bool + 'static + Send + Sync>(
        field: impl Into<String>,
        fun: F,
    ) -> Step {
        Step::Filter(
            Some(field.into()),
            Arc::new(move |value: &Value| deserialize(value).is_some_and(&fun)),
        )
    }

    pub fn filter_here<D: DeserializeOwned, F: Fn(D) -> bool + 'static + Send + Sync>(
        fun: F,
    ) -> Step {
        Step::Filter(
            None,
            Arc::new(move |value: &Value| deserialize(value).is_some_and(&fun)),
        )
    }
}

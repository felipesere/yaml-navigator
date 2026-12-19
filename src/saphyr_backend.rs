//! The `saphyr` backend: everything that knows about `saphyr::YamlOwned`.
use std::sync::Arc;

use saphyr::{Yaml, YamlEmitter};
use serde::de::DeserializeOwned;

use crate::Step;

pub type Value = saphyr::YamlOwned;

pub(crate) fn field<'a>(node: &'a Value, f: &str) -> Option<&'a Value> {
    node.as_mapping_get(f)
}

pub(crate) fn field_mut<'a>(node: &'a mut Value, f: &str) -> Option<&'a mut Value> {
    node.as_mapping_get_mut(f)
}

pub(crate) fn index(node: &Value, idx: usize) -> Option<&Value> {
    node.as_sequence_get(idx)
}

pub(crate) fn index_mut(node: &mut Value, idx: usize) -> Option<&mut Value> {
    node.as_sequence_get_mut(idx)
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

/// `serde-saphyr` only deserializes from text, so round-trip the node through the emitter.
fn deserialize<D: DeserializeOwned>(value: &Value) -> Option<D> {
    let mut yaml_str = String::new();
    YamlEmitter::new(&mut yaml_str)
        .dump(&Yaml::from(value))
        .ok()?;
    serde_saphyr::from_str(&yaml_str).ok()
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

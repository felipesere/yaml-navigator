//! The `saphyr` backend: everything that knows about `saphyr::YamlOwned`.
use std::sync::Arc;

use saphyr::{ScalarOwned, YamlOwned};
use serde::de::{
    self,
    value::{MapAccessDeserializer, MapDeserializer, SeqDeserializer},
    DeserializeOwned, IntoDeserializer, Visitor,
};

use crate::Step;

pub type Value = saphyr::YamlOwned;

pub(crate) fn field<'a>(node: &'a Value, f: &str) -> Option<&'a Value> {
    node.as_mapping_get(f)
}

pub(crate) fn field_mut<'a>(node: &'a mut Value, f: &str) -> Option<&'a mut Value> {
    node.as_mapping_get_mut(f)
}

/// Like `field_mut`, but adds `f` (as `null`) if it is missing.
/// A `null` node is turned into an empty mapping first. Any other non-mapping gives `None`.
pub(crate) fn field_or_insert_mut<'a>(node: &'a mut Value, f: &str) -> Option<&'a mut Value> {
    if node.is_null() {
        *node = YamlOwned::Mapping(saphyr::MappingOwned::new());
    }
    let YamlOwned::Mapping(map) = node else {
        return None;
    };
    Some(
        map.entry(YamlOwned::Value(ScalarOwned::String(f.to_string())))
            .or_insert(YamlOwned::Value(ScalarOwned::Null)),
    )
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

fn deserialize<D: DeserializeOwned>(value: &Value) -> Option<D> {
    D::deserialize(Node(value)).ok()
}

/// Deserializes straight from a parsed node, without going through text.
struct Node<'a>(&'a YamlOwned);

impl<'de> de::Deserializer<'de> for Node<'de> {
    type Error = de::value::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.0 {
            YamlOwned::Value(ScalarOwned::Null) => visitor.visit_unit(),
            YamlOwned::Value(ScalarOwned::Boolean(b)) => visitor.visit_bool(*b),
            YamlOwned::Value(ScalarOwned::Integer(i)) => visitor.visit_i64(*i),
            YamlOwned::Value(ScalarOwned::FloatingPoint(f)) => visitor.visit_f64(f.into_inner()),
            YamlOwned::Value(ScalarOwned::String(s)) => visitor.visit_borrowed_str(s),
            // a scalar whose type has not been resolved yet
            YamlOwned::Representation(s, _, _) => visitor.visit_borrowed_str(s),
            YamlOwned::Sequence(seq) => {
                let mut access = SeqDeserializer::new(seq.iter().map(Node));
                let value = visitor.visit_seq(&mut access)?;
                access.end()?;
                Ok(value)
            }
            YamlOwned::Mapping(map) => {
                let mut access = MapDeserializer::new(map.iter().map(|(k, v)| (Node(k), Node(v))));
                let value = visitor.visit_map(&mut access)?;
                access.end()?;
                Ok(value)
            }
            YamlOwned::Tagged(_, inner) => Node(inner).deserialize_any(visitor),
            YamlOwned::Alias(_) | YamlOwned::BadValue => {
                Err(de::Error::custom("unsupported YAML node"))
            }
        }
    }

    /// `~` is `None`, anything else is `Some(..)`
    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self.0 {
            YamlOwned::Value(ScalarOwned::Null) => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    /// Either a bare string for a unit variant, or `{ Variant: data }`
    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        match self.0 {
            YamlOwned::Value(ScalarOwned::String(s)) => {
                visitor.visit_enum(s.as_str().into_deserializer())
            }
            YamlOwned::Mapping(map) if map.len() == 1 => {
                let (k, v) = map.iter().next().expect("checked the length");
                visitor.visit_enum(MapAccessDeserializer::new(MapDeserializer::new(
                    std::iter::once((Node(k), Node(v))),
                )))
            }
            _ => Err(de::Error::custom("expected an enum")),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_newtype_struct(self)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct map struct
        identifier ignored_any
    }
}

/// Lets `SeqDeserializer` and `MapDeserializer` hand out a `Node` for each child.
impl<'de> IntoDeserializer<'de, de::value::Error> for Node<'de> {
    type Deserializer = Self;

    fn into_deserializer(self) -> Self {
        self
    }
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

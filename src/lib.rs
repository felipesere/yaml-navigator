#![forbid(unsafe_code)]
use std::borrow::Borrow;
use std::collections::VecDeque;
use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;

use address::{find_more_addresses, Address};

use crate::address::LocationFragment;

mod address;

#[cfg(feature = "saphyr")]
mod saphyr_backend;
#[cfg(feature = "serde")]
mod serde_backend;

#[cfg(feature = "saphyr")]
use saphyr_backend as backend;
#[cfg(feature = "serde")]
use serde_backend as backend;

/// The YAML node type of the enabled backend.
pub use backend::Value;
pub use gat_lending_iterator::LendingIterator;

#[cfg(all(feature = "serde", feature = "saphyr"))]
compile_error!("features `serde` and `saphyr` are mutually exclusive");

#[cfg(not(any(feature = "serde", feature = "saphyr")))]
compile_error!("enable either the `serde` or `saphyr` feature");

#[macro_export]
macro_rules! step {
    ("*") => {
        $crate::Step::All
    };
    ($a:expr) => {
        $crate::Step::from($a)
    };
}

/// Builds a [`Query`] out of a list of steps.
///
/// An element is a field name, an index, a range, a [`Step`] (so `has!`, `not!`,
/// `where!`, `and!`, `or!` and `branch!` all fit) — or another [`Query`], whose
/// steps are spliced into the one being built. Splicing is flat: there is no
/// nesting and no scope, so
///
/// ```text
/// query!["a", query!["x", "y"], "b"]  ==  query!["a", "x", "y", "b"]
/// ```
///
/// A spliced query therefore **moves** the cursor, unlike [`has!`] and [`not!`],
/// which only ask whether it matches.
#[macro_export]
macro_rules! query {
    ($($a:expr $(,)?)+) => {{

        let mut steps: Vec<$crate::Step> = Vec::new();
        $(
            steps.extend($crate::Query::from($a).steps().iter().cloned());
        )+
        $crate::Query::from(steps)
    }};
}

#[macro_export]
macro_rules! ensure {
    ($($a:expr $(,)?)+) => {{
        let mut steps: Vec<$crate::Step> = Vec::new();
        $(
            steps.push($crate::Step::from($a));
        )+

        $crate::Step::Ensure(Query::from(steps))
    }};
}

#[macro_export]
macro_rules! r#where {
    ($field:literal => $body:expr) => {{
        $crate::Step::filter($field, $body)
    }};
    ($body:expr) => {{
        $crate::Step::filter_here($body)
    }};
}

/// Checks that the sub-query matches somewhere below the
/// current node, without moving there. Use a following step
/// to carry on in whichever direction you actually want.
#[macro_export]
macro_rules! has {
    ($sub_query:expr) => {{
        $crate::Step::has($sub_query)
    }};
}

#[macro_export]
macro_rules! and {
    ($($a:expr $(,)?)+) => {{
        $crate::Step::And(vec![$($a.into(),)+])
    }};
}

#[macro_export]
macro_rules! or {
    ($($a:expr $(,)?)+) => {{
        $crate::Step::Or(vec![$($a.into(),)+])
    }};
}

#[macro_export]
macro_rules! branch {
    ($($a:expr $(,)?)+) => {{
        $crate::Step::Branch(vec![$($a.into(),)+])
    }};
}

/// The mirror of [`has!`]: checks that the sub-query matches
/// *nowhere* below the current node, without moving there.
#[macro_export]
macro_rules! not {
    ($sub_query:expr) => {{
        $crate::Step::not($sub_query)
    }};
}

#[derive(Clone, Debug, Default)]
pub struct Query {
    steps: Arc<[Step]>,
}

impl Query {
    /// All steps of this query.
    #[doc(hidden)]
    pub fn steps(&self) -> &[Step] {
        &self.steps
    }

    pub fn try_as_address(&self) -> Option<Address> {
        let mut a = Address::default();
        for s in &*self.steps {
            match s {
                Step::Field(x) => a.0.push(LocationFragment::Field(x.clone())),
                Step::At(x) => a.0.push(LocationFragment::Index(*x)),
                _ => {}
            }
        }
        Some(a)
    }
}

pub(crate) type FilterFn = Arc<dyn Fn(&Value) -> bool + Send + Sync>;

/// Steps that can be taken in a query
#[derive(Clone)]
pub enum Step {
    /// Having a recursive step changes the search mode to recursive
    /// For example the sequence of steps [Field("a"), Recursive, Field("b")]
    /// means that after matching field "a", any field "b" at any depth is a match.
    Recursive,

    /// A field step simply matches on a field of a mapping. If the current object is anything else
    /// the search fails
    Field(String),

    /// An And field will match if all the sub-queries match.
    /// Importantly, the subqueries won't change the object that the query currently
    /// Executues on.
    ///
    /// Example:  [Field("start"), Field("a"), And([Field("b"), Field("c")]), Field("z")]
    /// will match a YAML object like this and yield the node `z`:
    /// ```yaml
    /// start:
    ///   a:
    ///    z: some-value
    ///   b: 1
    ///   c: 2
    /// ```
    ///
    /// Example:  [Field("start"), Field("aaa"), And([Field("b"), Field("c")]))]
    /// will match a YAML object like this and yield the node `a` because `And(...)` does not
    /// change what item is yielded:
    /// ```yaml
    /// start:
    ///   a:
    ///    z: some-value
    ///   b: 1
    ///   c: 2
    /// ```
    And(Vec<Query>),

    /// An Or field will match if any of the sub-queries match.
    /// Importantly, the subqueries won't change the object that the query currently
    /// Executues on.
    ///
    /// Example:  [Field("start"), Field("a"), Or([Field("b"), Field("c")]), Field("z")]
    /// will match either of these YAML object like this and yield the node `z`:
    /// ```yaml
    /// start:
    ///   a:
    ///    z: some-value
    ///   c: 2
    /// ```
    ///
    /// ```yaml
    /// start:
    ///   a:
    ///    z: some-value
    ///   c: 2
    /// ```
    ///
    /// Example:  [Field("start"), Field("a"), Or([Field("b"), Field("c")]))]
    /// will match a YAML object like this and yield the node `a` because `Or(...)` does not
    /// change what item is yielded:
    /// ```yaml
    /// start:
    ///   a:
    ///    z: some-value
    ///   c: 2
    /// ```
    Or(Vec<Query>),

    /// A `Branch` step will yield whatever the remaining queries yield.
    ///
    /// Example: the steps [Field("start"), Brnach([Field("a")], [Field("b"), Field("c)")])]
    /// will yield "a: 12" and "c: other""
    /// ```yaml
    /// start:
    ///   a: 12
    ///   b:
    ///     c: other
    /// ```
    Branch(Vec<Query>),
    At(usize),
    All,
    Filter(Option<String>, FilterFn),
    Has(Query),
    Not(Query),
    Range(Range<usize>),
    Ensure(Query),
}

impl std::fmt::Display for Step {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self, f)
    }
}

impl<S: Into<Step>> From<S> for Query {
    fn from(value: S) -> Self {
        let step = value.into();
        Query {
            steps: Arc::from(vec![step]),
        }
    }
}

impl From<Vec<Step>> for Query {
    fn from(steps: Vec<Step>) -> Self {
        Query {
            steps: Arc::from(steps),
        }
    }
}

impl From<String> for Step {
    fn from(value: String) -> Self {
        Step::from(value.as_str())
    }
}

impl From<&str> for Step {
    fn from(value: &str) -> Self {
        match value {
            "*" => Step::All,
            "..." => Step::Recursive,
            _ => Step::Field(value.to_string()),
        }
    }
}

impl From<usize> for Step {
    fn from(value: usize) -> Self {
        Step::At(value)
    }
}

impl From<Range<usize>> for Step {
    fn from(value: Range<usize>) -> Self {
        Step::Range(value)
    }
}

impl Step {
    pub fn at(value: usize) -> Step {
        Step::At(value)
    }

    pub fn range(value: Range<usize>) -> Step {
        Step::Range(value)
    }

    pub fn field<S: Into<String>>(value: S) -> Step {
        Step::Field(value.into())
    }

    pub fn has(query: impl Into<Query>) -> Step {
        Step::Has(query.into())
    }

    pub fn not(query: impl Into<Query>) -> Step {
        Step::Not(query.into())
    }
}

impl std::fmt::Debug for Step {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Field(arg0) => f.debug_tuple("Field").field(arg0).finish(),
            Self::And(arg0) => f.debug_tuple("And").field(arg0).finish(),
            Self::Branch(arg0) => f.debug_tuple("Branch").field(arg0).finish(),
            Self::Or(arg0) => f.debug_tuple("Or").field(arg0).finish(),
            Self::At(arg0) => f.debug_tuple("Index").field(arg0).finish(),
            Self::All => write!(f, "All"),
            Self::Range(r) => f.debug_tuple("Range").field(r).finish(),
            Self::Filter(arg0, _arg1) => f.debug_tuple("Filter").field(arg0).finish(),
            Self::Has(sub_query) => f.debug_tuple("Has").field(sub_query).finish(),
            Self::Not(sub_query) => f.debug_tuple("Not").field(sub_query).finish(),
            Self::Recursive => write!(f, "Recursive"),
            Self::Ensure(sub_query) => f.debug_tuple("Ensure").field(sub_query).finish(),
        }
    }
}

pub struct Hit<'a> {
    root: &'a mut Value,
    path: Address,
    // The chunk of the query that we still need to create
    missing_address_chunk: Option<Address>,
}

impl Hit<'_> {
    pub fn path(&self) -> Path {
        let adr = if let Some(missing) = &self.missing_address_chunk {
            self.path.append(missing)
        } else {
            self.path.clone()
        };
        adr.into()
    }

    // None if the path does not exist in the document
    pub fn value_mut(&mut self) -> Option<&mut Value> {
        let root = &self.root;
        let adr = if let Some(missing) = &self.missing_address_chunk {
            &self.path.append(missing)
        } else {
            &self.path
        };
        get_mut(self.root, adr)
    }

    // overwrite, or create the path and then write
    pub fn set(&mut self, value: Value) -> &mut Value {
        let missing = self.missing_address_chunk.take().unwrap_or_default();

        // The part before `ensure![..]` existed when this hit was found.
        let mut node = get_mut(self.root, &self.path)
            .expect("the existing part of a hit's path is in the document");

        // Walk the missing part, adding an empty slot for each fragment that is not there yet.
        // When nothing is missing this is a no-op and `set` simply overwrites.
        for fragment in missing.iter() {
            node = match fragment {
                LocationFragment::Field(f) => backend::field_or_insert_mut(node, f.as_str()),
                LocationFragment::Index(i) => backend::index_mut(node, *i),
            }
            .expect("ensure![..] can only create fields inside mappings or nulls");
        }

        self.path = self.path.append(&missing);
        *node = value;
        node
    }

    // only set if the value did not exist in the first place
    pub fn or_set(&mut self, value: Value) -> &mut Value {
        todo!()
    }

    // Remove the entry from the document
    pub fn delete(self) -> Option<Value> {
        todo!()
    }
}

/// A possible hit that warrants further investigation.
#[derive(Debug)]
pub(crate) struct Candidate {
    /// Where the match started. Deliberatly not an address to not borrow from the `Value`
    pub(crate) starting_point: Address,
    /// the next step in the root Query to account for
    next_step: usize,
    pub(crate) search_kind: SearchKind,
}

/// The kind of search process we are in
#[derive(Debug, Default, Clone)]
pub(crate) enum SearchKind {
    /// Just searching from the root of the tree downwards
    #[default]
    Normal,
    /// Could match anywhere in the tree
    Recursive,
}

pub struct ManyResults<'input, Q> {
    candidates: VecDeque<Candidate>,
    root_node: &'input Value,
    query: Q,
}

/// A bit `Context` that goes along with
/// the [`Value`]s that are yielded
/// when iterating over a document.
#[derive(Debug)]
pub struct Context {
    pub path: Path,
}

#[derive(Debug, Clone)]
pub struct Path(Vec<LocationFragment>);

impl Path {
    /// Represents the path as a jq-ish
    /// string like `.foo[12].bar`
    pub fn as_jq(&self) -> String {
        let mut buf = "".to_string();
        for s in &self.0 {
            match s {
                LocationFragment::Field(f) => {
                    buf.push('.');
                    buf.push_str(f);
                }
                LocationFragment::Index(at) => {
                    buf.push('[');
                    buf.push_str(&at.to_string());
                    buf.push(']');
                }
            }
        }
        buf
    }
}

impl From<Address> for Path {
    fn from(value: Address) -> Self {
        Self(value.0)
    }
}

impl<'input, Q: Borrow<Query>> Iterator for ManyResults<'input, Q> {
    type Item = (Context, &'input Value);

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(path_to_explore) = self.candidates.pop_front() {
            let found = find_more_addresses(path_to_explore, self.query.borrow(), self.root_node);
            self.candidates.extend(found.branching);

            if let Some(address) = found.hit {
                let node = get(self.root_node, &address);
                if let Some(v) = node {
                    return Some((
                        Context {
                            path: address.into(),
                        },
                        v,
                    ));
                }
            };
        }

        None
    }
}

fn get_mut<'a>(node: &'a mut Value, adr: &Address) -> Option<&'a mut Value> {
    let mut current_node = Some(node);
    for fragment in &adr.0 {
        let actual_node = current_node?;
        match fragment {
            LocationFragment::Field(f) => current_node = backend::field_mut(actual_node, f),
            LocationFragment::Index(i) => current_node = backend::index_mut(actual_node, *i),
        }
    }

    current_node
}

fn get<'a>(node: &'a Value, adr: &Address) -> Option<&'a Value> {
    let mut current_node = Some(node);
    for fragment in &adr.0 {
        let actual_node = current_node?;
        match fragment {
            LocationFragment::Field(f) => current_node = backend::field(actual_node, f),
            LocationFragment::Index(i) => current_node = backend::index(actual_node, *i),
        }
    }

    current_node
}

pub struct ManyMutResults<'input, Q> {
    candidates: VecDeque<Candidate>,
    // the addresses here have to be relative to the root
    found_addresses: VecDeque<Address>,
    root_node: &'input mut Value,
    query: Q,
}

impl<'input, Q: Borrow<Query>> gat_lending_iterator::LendingIterator for ManyMutResults<'input, Q> {
    type Item<'a>
        = (Context, &'a mut Value)
    where
        Self: 'a;

    fn next(&mut self) -> Option<Self::Item<'_>> {
        while let Some(path_to_explore) = self.candidates.pop_front() {
            let found = find_more_addresses(path_to_explore, self.query.borrow(), self.root_node);
            self.candidates.extend(found.branching);

            if let Some(address) = found.hit {
                self.found_addresses.push_back(address);
            }
        }

        while let Some(address) = self.found_addresses.pop_front() {
            // Check with a shared borrow first so that the mutable borrow
            // below only ever flows into the `return`. Handing out the
            // `&mut` conditionally is what borrowck (pre-polonius) rejects.
            if get(self.root_node, &address).is_none() {
                continue;
            }
            let found_node = get_mut(self.root_node, &address).expect("just checked it is there");

            return Some((
                Context {
                    path: address.into(),
                },
                found_node,
            ));
        }
        None
    }
}

pub fn navigate_iter<'input, Q: Borrow<Query>>(
    root_node: &'input Value,
    query: Q,
) -> ManyResults<'input, Q> {
    ManyResults {
        query,
        root_node,
        candidates: VecDeque::from([Candidate {
            starting_point: Address::default(),
            next_step: 0,
            search_kind: SearchKind::Normal,
        }]),
    }
}

pub fn navigate_iter_mut<'input, Q: Borrow<Query>>(
    input: &'input mut Value,
    query: Q,
) -> ManyMutResults<'input, Q> {
    ManyMutResults {
        query,
        root_node: input,
        candidates: VecDeque::from_iter([Candidate {
            starting_point: Address::default(),
            next_step: 0,
            search_kind: SearchKind::Normal,
        }]),
        found_addresses: VecDeque::default(),
    }
}

pub struct ManyHitResults<'input, Q> {
    candidates: VecDeque<Candidate>,
    // the addresses here have to be relative to the root
    addresses: VecDeque<(Address, Option<Address>)>,
    root_node: &'input mut Value,
    query: Q,
}

impl<'input, Q: Borrow<Query> + Debug> gat_lending_iterator::LendingIterator
    for ManyHitResults<'input, Q>
{
    type Item<'a>
        = Hit<'a>
    where
        Self: 'a;

    fn next(&mut self) -> Option<Self::Item<'_>> {
        while let Some(path_to_explore) = self.candidates.pop_front() {
            let found = find_more_addresses(path_to_explore, self.query.borrow(), self.root_node);
            dbg!(&found);
            self.candidates.extend(found.branching);

            if let Some(address) = found.hit {
                self.addresses.push_back((address, None));
            }

            if let Some((address, missing)) = found.requires_creation {
                self.addresses.push_back((address, Some(missing)));
            }
        }

        while let Some((address, ensure_address)) = self.addresses.pop_front() {
            // Check with a shared borrow first so that the mutable borrow
            // below only ever flows into the `return`. Handing out the
            // `&mut` conditionally is what borrowck (pre-polonius) rejects.
            let addr_to_test = if let Some(other) = &ensure_address {
                address.append(other)
            } else {
                address.clone()
            };

            if get(self.root_node, &addr_to_test).is_some() {
                let found_node =
                    get_mut(self.root_node, &addr_to_test).expect("just checked it is there");

                return Some(Hit {
                    root: self.root_node,
                    path: addr_to_test,
                    missing_address_chunk: None,
                });
            }

            if get(self.root_node, &address).is_some() {
                let found_node =
                    get_mut(self.root_node, &address).expect("just checked it is there");

                return Some(Hit {
                    root: self.root_node,
                    path: address,
                    missing_address_chunk: ensure_address,
                });
            }
        }
        None
    }
}

pub fn navigate_hits_mut<'input, Q: Borrow<Query>>(
    input: &'input mut Value,
    query: Q,
) -> ManyHitResults<'input, Q> {
    ManyHitResults {
        candidates: VecDeque::from_iter([Candidate {
            starting_point: Address::default(),
            next_step: 0,
            search_kind: SearchKind::Normal,
        }]),
        addresses: VecDeque::new(),
        root_node: input,
        query,
    }
}

#[cfg(test)]
mod tests {
    use gat_lending_iterator::LendingIterator;
    use std::assert_eq;

    use indoc::indoc;

    use super::*;

    #[cfg(feature = "serde")]
    pub fn parse(input: &str) -> Value {
        serde_yaml::from_str(input).unwrap()
    }

    #[cfg(feature = "saphyr")]
    pub fn parse(input: &str) -> Value {
        use saphyr::LoadableYamlNode;
        Value::load_from_str(input).unwrap().remove(0)
    }

    #[cfg(feature = "serde")]
    pub fn dump(input: &Value) -> String {
        serde_yaml::to_string(input).unwrap()
    }

    #[cfg(feature = "saphyr")]
    pub fn dump(input: &Value) -> String {
        let mut out = String::new();
        saphyr::YamlEmitter::new(&mut out)
            .dump(&saphyr::Yaml::from(input))
            .unwrap();
        let mut out = out.strip_prefix("---\n").unwrap_or(&out).to_string();
        out.push('\n');
        out
    }

    #[cfg(feature = "serde")]
    fn string(raw: &str) -> Value {
        Value::from(raw)
    }

    #[cfg(feature = "saphyr")]
    fn string(raw: &str) -> Value {
        Value::Value(saphyr::ScalarOwned::String(raw.to_string()))
    }

    #[cfg(feature = "serde")]
    fn num(raw: i64) -> Value {
        Value::from(raw)
    }

    #[cfg(feature = "saphyr")]
    fn num(raw: i64) -> Value {
        Value::Value(saphyr::ScalarOwned::Integer(raw))
    }

    #[cfg(feature = "serde")]
    pub fn mapping<'a, I: IntoIterator<Item = (&'a str, Value)>>(vals: I) -> Value {
        Value::Mapping(vals.into_iter().map(|(k, v)| (string(k), v)).collect())
    }

    #[cfg(feature = "saphyr")]
    pub fn mapping<'a, I: IntoIterator<Item = (&'a str, Value)>>(vals: I) -> Value {
        Value::Mapping(vals.into_iter().map(|(k, v)| (string(k), v)).collect())
    }

    #[test]
    fn it_works() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                  surname: Sere
                  age: 32
                  address:
                    street: Foo
                    postcode: 12345
                    city: Legoland
                  hobbies:
                    - tennis
                    - computer
                - name: Charlotte
                  surname: Fereday
                  age: 31
                  address:
                    street: Bar
                    postcode: 12345
                    city: Legoland
                  sports:
                   - swimming
                   - yoga
            "#};
        let yaml = parse(raw);

        let first_persons_name = query!["people", 0, "name",];

        let (ctx, felipe) = navigate_iter(&yaml, &first_persons_name).next().unwrap();
        assert_eq!(felipe, &string("Felipe"));
        assert_eq!(&ctx.path.as_jq(), ".people[0].name");

        let yoga = query!("people", "*", "sports", 1,);

        let yoga: Vec<_> = navigate_iter(&yaml, &yoga)
            .map(|(ctx, val)| (ctx.path.as_jq(), val))
            .collect();
        assert_eq!(
            yoga,
            vec![(".people[1].sports[1]".to_string(), &string("yoga"))]
        );
    }

    #[test]
    fn range_of_indizes() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                - name: Charlotte
                - name: Alice
                - name: Bob
                - name: Malory
        "#};

        let query = query!("people", 1..4, "name",);

        let yaml = parse(raw);

        let names: Vec<_> = navigate_iter(&yaml, &query)
            .filter_map(|(_ctx, v)| v.as_str())
            .collect();

        assert_eq!(names, vec!["Charlotte", "Alice", "Bob"]);
    }

    #[test]
    fn filter_clause() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                  surname: Sere
                  age: 32
                  address:
                    street: Foo
                    postcode: 12345
                    city: Legoland
                  hobbies:
                    - tennis
                    - computer
                - name: Charlotte
                  surname: Fereday
                  age: 31
                  address:
                    street: Bar
                    postcode: 12345
                    city: Legoland
                  sports:
                   - swimming
                   - yoga
            "#};
        let yaml = parse(raw);

        let names_of_people_aged_over_31 = query![
            "people",
            "*",
            r#where!("age" => |age: u32| age > 30),
            "name",
        ];

        let (_, felipe) = navigate_iter(&yaml, &names_of_people_aged_over_31)
            .next()
            .unwrap();
        assert_eq!(felipe, &string("Felipe"));
    }

    #[test]
    fn find_nothing() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                  surname: Sere
                  age: 32
                  address:
                    street: Foo
                    postcode: 12345
                    city: Legoland
                  hobbies:
                    - tennis
                    - computer
                - name: Charlotte
                  surname: Fereday
                  age: 31
                  address:
                    street: Bar
                    postcode: 12345
                    city: Legoland
                  sports:
                   - swimming
                   - yoga
            "#};
        let yaml = parse(raw);

        let missing_property = query!["people", "*", "car"];

        let no_one = navigate_iter(&yaml, &missing_property).next();
        assert!(no_one.is_none());

        let filter_does_not_match = query!["people", r#where!("age" => |age: u32| age < 4),];

        let no_one = navigate_iter(&yaml, &filter_does_not_match).next();
        assert!(no_one.is_none());
    }

    #[test]
    fn filter_on_mapping() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                  surname: Sere
                  age: 32
                  address:
                    street: Foo
                    postcode: 12345
                    city: Legoland
                  hobbies:
                    - tennis
                    - computer
                - name: Charlotte
                  surname: Fereday
                  age: 31
                  address:
                    street: Bar
                    postcode: 12345
                    city: Legoland
                  sports:
                   - swimming
                   - yoga
            "#};
        let yaml = parse(raw);

        let finds_address = query![
            "people",
            "*",
            "address",
            r#where!("street" => |street: String| street == "Foo")
        ];

        let felipe: Vec<_> = navigate_iter(&yaml, &finds_address).collect();
        assert_eq!(felipe.len(), 1);
    }

    #[test]
    fn filter_on_mapping_stays_on_the_mapping() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                  age: 32
                - name: Charlotte
                  age: 31
            "#};
        let yaml = parse(raw);

        let names_of_people_older_than_31 = query![
            "people",
            "*",
            r#where!("age" => |age: u32| age > 31),
            "name"
        ];

        let names: Vec<_> = navigate_iter(&yaml, &names_of_people_older_than_31)
            .map(|(ctx, val)| (ctx.path.as_jq(), val))
            .collect();

        assert_eq!(
            names,
            vec![(".people[0].name".to_string(), &string("Felipe"))]
        );
    }

    #[test]
    fn filter_on_sequence_skips_entries_without_the_field() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                - surname: Fereday
                - name: Charlotte
            "#};
        let yaml = parse(raw);

        let charlotte = query![
            "people",
            "*",
            r#where!("name" => |name: String| name == "Charlotte"),
            "name"
        ];

        let found: Vec<_> = navigate_iter(&yaml, &charlotte)
            .map(|(ctx, val)| (ctx.path.as_jq(), val))
            .collect();

        assert_eq!(
            found,
            vec![(".people[2].name".to_string(), &string("Charlotte"))]
        );
    }

    #[test]
    fn a_named_query_reused_as_a_predicate() {
        let raw = indoc! {r#"
            people:
            - name: Felipe
              surname: Sere
              age: 32
              address:
                street: Foo
                postcode: 12345
                city: Legoland
              hobbies:
                - tennis
                - computer
            - name: Charlotte
              surname: Fereday
              age: 31
              address:
                street: Bar
                postcode: 12345
                city: Legoland
              sports:
               - swimming
               - yoga
            "#};
        let yaml = parse(raw);

        let live_on_foo_street = query![
            "address",
            r#where!("street" => |street: String| street == "Foo"),
        ];

        let finds_address = query!["people", "*", has![live_on_foo_street],];

        let felipe: Vec<_> = navigate_iter(&yaml, &finds_address).collect();
        assert_eq!(felipe.len(), 1);
    }

    #[test]
    fn a_key_that_is_literally_a_dot_is_just_a_key() {
        let raw = indoc! {r#"
            weird:
              ".": value
            "#};
        let mut yaml = parse(raw);

        let dot_key = query!["weird", "."];

        let found: Vec<_> = navigate_iter(&yaml, &dot_key)
            .map(|(_ctx, val)| val)
            .collect();
        assert_eq!(found, vec![&string("value")]);

        {
            let mut iter = navigate_iter_mut(&mut yaml, &dot_key);
            while let Some((_ctx, val)) = iter.next() {
                *val = string("changed");
            }
        }

        let after: Vec<_> = navigate_iter(&yaml, &dot_key)
            .map(|(_ctx, val)| val)
            .collect();
        assert_eq!(after, vec![&string("changed")]);
    }

    #[test]
    fn filtering_scalars_that_are_not_strings() {
        let raw = indoc! {r#"
            ports:
                - 80
                - 443
            flags:
                - true
                - false
            nothing:
            "#};
        let yaml = parse(raw);

        let https = query!["ports", "*", r#where!(|port: u32| port == 443)];
        let https: Vec<_> = navigate_iter(&yaml, &https)
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect();
        assert_eq!(https, vec![".ports[1]"]);

        let enabled = query!["flags", "*", r#where!(|flag: bool| flag)];
        let enabled: Vec<_> = navigate_iter(&yaml, &enabled)
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect();
        assert_eq!(enabled, vec![".flags[0]"]);

        let empty = query!["nothing", r#where!(|v: Option<u32>| v.is_none())];
        let empty: Vec<_> = navigate_iter(&yaml, &empty)
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect();
        assert_eq!(empty, vec![".nothing"]);
    }

    #[test]
    fn filtering_a_whole_node_rather_than_one_of_its_fields() {
        #[derive(serde::Deserialize)]
        struct Person {
            age: u64,
        }

        let raw = indoc! {r#"
            people:
                - name: Felipe
                  age: 42
                - name: Charlotte
                  age: 12
            "#};
        let yaml = parse(raw);

        // a `where!` without a field asks about the node we are standing on,
        // and that node can be a mapping...
        let grown_ups = query!["people", "*", r#where!(|person: Person| person.age > 30)];
        let grown_ups: Vec<_> = navigate_iter(&yaml, &grown_ups)
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect();
        assert_eq!(grown_ups, vec![".people[0]"]);

        // ...or a sequence
        let a_crowd = query![
            "people",
            r#where!(|people: Vec<serde::de::IgnoredAny>| people.len() > 1)
        ];
        let a_crowd: Vec<_> = navigate_iter(&yaml, &a_crowd)
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect();
        assert_eq!(a_crowd, vec![".people"]);
    }

    #[test]
    fn a_filter_does_not_walk_a_sequence_by_itself() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                  age: 42
                - name: Charlotte
                  age: 12
            "#};
        let yaml = parse(raw);

        // a `where!` asks its question of a single node. Standing on the
        // sequence there is no `name` to ask about, and the filter will not
        // walk into the entries looking for one, so nothing matches.
        let without_a_star = query![
            "people",
            r#where!("name" => |name: String| name == "Felipe"),
            "name"
        ];
        let without_a_star: Vec<_> = navigate_iter(&yaml, &without_a_star)
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect();
        assert_eq!(without_a_star, Vec::<String>::new());

        // the `"*"` that walks into each person has to be spelled out
        let with_a_star = query![
            "people",
            "*",
            r#where!("name" => |name: String| name == "Felipe"),
            "name"
        ];
        let with_a_star: Vec<_> = navigate_iter(&yaml, &with_a_star)
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect();
        assert_eq!(with_a_star, vec![".people[0].name"]);
    }

    #[test]
    fn filtering_the_current_node_does_not_show_up_in_the_path() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                  hobbies:
                    - tennis
                    - computer
            "#};
        let yaml = parse(raw);

        let tennis = query![
            "people",
            "*",
            "hobbies",
            "*",
            r#where!(|hobby: String| hobby == "tennis")
        ];

        let tennis: Vec<_> = navigate_iter(&yaml, &tennis)
            .map(|(ctx, val)| (ctx.path.as_jq(), val))
            .collect();

        assert_eq!(
            tennis,
            vec![(".people[0].hobbies[0]".to_string(), &string("tennis"))]
        );
    }

    #[test]
    fn and_or_and_branch_work_on_sequences_too() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                - name: Charlotte
            "#};
        let yaml = parse(raw);

        // `branch` collects the addresses of both arms and carries on from each
        let both_people = query!["people", branch![query![0], query![1]], "name"];

        let names: Vec<_> = navigate_iter(&yaml, &both_people)
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect();
        assert_eq!(names, vec![".people[0].name", ".people[1].name"]);

        // `and` needs every arm to match the sequence
        let at_least_two_named = query![
            "people",
            and![query![0, "name"], query![1, "name"]],
            0,
            "name"
        ];

        let names: Vec<_> = navigate_iter(&yaml, &at_least_two_named)
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect();
        assert_eq!(names, vec![".people[0].name"]);

        // `or` is happy with the second arm, even though there is no 5th person
        let any_of_the_two_named = query![
            "people",
            or![query![5, "name"], query![1, "name"]],
            1,
            "name"
        ];

        let names: Vec<_> = navigate_iter(&yaml, &any_of_the_two_named)
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect();
        assert_eq!(names, vec![".people[1].name"]);
    }

    #[test]
    fn has_checks_a_subtree_without_moving_the_cursor() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                  address:
                    street: Foo
                - name: Charlotte
                  address:
                    street: Bar
                - name: Alice
            "#};
        let yaml = parse(raw);

        let names_of_people_on_foo_street = query![
            "people",
            "*",
            has![query![
                "address",
                r#where!("street" => |street: String| street == "Foo")
            ]],
            "name"
        ];

        let names: Vec<_> = navigate_iter(&yaml, &names_of_people_on_foo_street)
            .map(|(ctx, val)| (ctx.path.as_jq(), val))
            .collect();

        assert_eq!(
            names,
            vec![(".people[0].name".to_string(), &string("Felipe"))]
        );
    }

    #[test]
    fn logical_and_connecting_two_subqueries() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                  surname: Sere
                  age: 32
                  address:
                    street: Foo
                    postcode: 12345
                    city: Legoland
                  hobbies:
                    - tennis
                    - computer
                - name: Charlotte
                  surname: Fereday
                  age: 31
                  address:
                    street: Bar
                    postcode: 12345
                    city: Legoland
                  sports:
                   - swimming
                   - yoga
            "#};
        let yaml = parse(raw);

        let age_of_people_living_on_foo_street_playing_tennis = query![
            "people",
            "*",
            and![
                query!(
                    "address",
                    r#where!("street" => |name: String| name == "Foo")
                ),
                query!("hobbies", "*", r#where!(|hobby: String| hobby == "tennis")),
            ],
            "age"
        ];

        let felipe: Vec<_> =
            navigate_iter(&yaml, &age_of_people_living_on_foo_street_playing_tennis)
                .map(|(_ctx, v)| v)
                .collect();
        assert_eq!(felipe, vec![&num(32)]);
    }

    #[test]
    fn logical_or_for_alternatives() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                  surname: Sere
                  age: 32
                  address:
                    street: Foo
                    postcode: 12345
                    city: Legoland
                  hobbies:
                    - tennis
                    - computer
                - name: Charlotte
                  surname: Fereday
                  age: 31
                  address:
                    street: Bar
                    postcode: 12345
                    city: Legoland
                  sports:
                   - swimming
                   - yoga
            "#};
        let yaml = parse(raw);

        let computer_or_swimming = query![
            "people",
            "*",
            or![
                query!(
                    "hobbies",
                    "*",
                    r#where!(|hobby: String| hobby == "computer")
                ),
                query!("sports", "*", r#where!(|sport: String| sport == "swimming")),
            ],
            "age"
        ];

        let both: Vec<_> = navigate_iter(&yaml, &computer_or_swimming)
            .map(|(_ctx, v)| v)
            .collect();
        assert_eq!(both, vec![&num(32), &num(31),]);
    }

    #[test]
    fn modify_found_values() {
        let raw = indoc! {r#"
            people:
                - name: Felipe
                  surname: Sere
                  age: 32
                  address:
                    street: Foo
                    postcode: 12345
                    city: Legoland
                  hobbies:
                    - tennis
                    - computer
                - name: Charlotte
                  surname: Fereday
                  age: 31
                  address:
                    street: Bar
                    postcode: 12345
                    city: Legoland
                  sports:
                   - swimming
                   - yoga
            "#};
        let mut yaml = parse(raw);

        let felipes_name = query![
            "people",
            "*",
            r#where!("name" => |name: String| name == "Felipe"),
            "name",
        ];

        {
            let mut iter = navigate_iter_mut(&mut yaml, &felipes_name);

            while let Some((_, name)) = iter.next() {
                *name = string("epileF");
            }
        }

        // compare documents rather than text: each backend
        // has its own opinion on how to indent sequences
        let expected = parse(indoc! {r#"
            people:
            - name: epileF
              surname: Sere
              age: 32
              address:
                street: Foo
                postcode: 12345
                city: Legoland
              hobbies:
              - tennis
              - computer
            - name: Charlotte
              surname: Fereday
              age: 31
              address:
                street: Bar
                postcode: 12345
                city: Legoland
              sports:
              - swimming
              - yoga
        "#});
        assert_eq!(yaml, expected);

        let hobbies_and_sport = query!["people", "*", branch!["hobbies", "sports"], "*"];

        let all: Vec<_> = navigate_iter(&yaml, &hobbies_and_sport).collect();
        assert_eq!(all.len(), 4);

        {
            let mut iter = navigate_iter_mut(&mut yaml, &hobbies_and_sport);
            while let Some((_ctx, hobby_or_sport)) = iter.next() {
                *hobby_or_sport = string("F1");
            }
        }

        // compare documents rather than text: each backend
        // has its own opinion on how to indent sequences
        let expected = parse(indoc! {r#"
            people:
            - name: epileF
              surname: Sere
              age: 32
              address:
                street: Foo
                postcode: 12345
                city: Legoland
              hobbies:
              - F1
              - F1
            - name: Charlotte
              surname: Fereday
              age: 31
              address:
                street: Bar
                postcode: 12345
                city: Legoland
              sports:
              - F1
              - F1
        "#});
        assert_eq!(yaml, expected);
    }

    #[test]
    fn recursive_search() {
        let mut yaml = parse(indoc! {r#"
            kind: Foo
            apiVersion: v1
            metadata:
              labels:
                alpha: 1
              annotations:
                bravo: 2
            spec:
              template:
                metadata:
                  labels:
                    charlie: 3
                  annotations:
                    delta: 4
                foo:
                  bar:
                    labels:
                      echo: 5
                    annotations:
                      foxtrott: 6
            "#});

        let annotations_everywhere = query!["...", "annotations"];

        let all: Vec<_> = navigate_iter(&yaml, &annotations_everywhere).collect();
        assert_eq!(3, all.len());

        {
            let mut iter = navigate_iter_mut(&mut yaml, &annotations_everywhere);
            while let Some((_ctx, annotations)) = iter.next() {
                if let Some(m) = annotations.as_mapping_mut() {
                    m.insert(string("new"), num(100));
                };
            }
        }

        expect_test::expect![[r#"
            kind: Foo
            apiVersion: v1
            metadata:
              labels:
                alpha: 1
              annotations:
                bravo: 2
                new: 100
            spec:
              template:
                metadata:
                  labels:
                    charlie: 3
                  annotations:
                    delta: 4
                    new: 100
                foo:
                  bar:
                    labels:
                      echo: 5
                    annotations:
                      foxtrott: 6
                      new: 100
        "#]]
        .assert_eq(&dump(&yaml));

        let labels: Vec<_> = navigate_iter(&yaml, &query!["spec", "...", "labels"]).collect();
        assert_eq!(2, labels.len());
    }

    #[test]
    fn negative_lookup() {
        let yaml = parse(indoc! {r#"
            kind: Foo
            apiVersion: v1
            metadata:
              labels:
                alpha: 1
            spec:
              template:
                metadata:
                foo:
                  bar:
                    labels:
                      echo: 5
                    annotations:
                      foxtrott: 6
            "#});

        let metadata_without_annotations = query!["...", "metadata", not!["annotations"]];

        let parents: Vec<_> = navigate_iter(&yaml, &metadata_without_annotations)
            .map(|(ctx, _)| ctx.path.as_jq())
            .collect();
        assert_eq!(parents, vec![".metadata", ".spec.template.metadata"]);

        let labels_of_metadata_without_annotations =
            query!["...", "metadata", not!["annotations"], "labels"];

        let labels: Vec<_> = navigate_iter(&yaml, &labels_of_metadata_without_annotations)
            .map(|(ctx, val)| (ctx.path.as_jq(), val))
            .collect();
        assert_eq!(1, labels.len());
        assert_eq!(
            labels[0],
            (
                ".metadata.labels".to_string(),
                &mapping([("alpha", num(1))]),
            )
        );
    }

    #[test]
    fn negative_lookup_below_the_root() {
        let yaml = parse(indoc! {r#"
            spec:
              template:
                metadata:
                  labels:
                    echo: 5
            "#});

        let labels_of_metadata_without_annotations =
            query!["...", "metadata", not!["annotations"], "labels"];

        let labels: Vec<_> = navigate_iter(&yaml, &labels_of_metadata_without_annotations)
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect();

        assert_eq!(labels, vec![".spec.template.metadata.labels"]);
    }

    #[test]
    fn negative_lookup_of_an_absent_field() {
        let yaml = parse(indoc! {r#"
            containers:
              - name: web
                metadata:
                  labels:
                    echo: 5
              - name: sidecar
            "#});

        let without_metadata = query!["containers", "*", not!["metadata"], "name"];

        let names: Vec<_> = navigate_iter(&yaml, &without_metadata)
            .map(|(ctx, val)| (ctx.path.as_jq(), val.as_str().unwrap().to_string()))
            .collect();

        assert_eq!(
            names,
            vec![(".containers[1].name".to_string(), "sidecar".to_string())]
        );
    }

    #[test]
    fn negative_lookup_takes_a_deep_query() {
        let yaml = parse(indoc! {r#"
            containers:
              - name: web
                metadata:
                  annotations:
                    alpha: 1
              - name: sidecar
                metadata:
                  labels:
                    beta: 2
            "#});

        let no_annotations = query![
            "containers",
            "*",
            not![query!["metadata", "annotations"]],
            "name"
        ];

        let names: Vec<_> = navigate_iter(&yaml, &no_annotations)
            .map(|(_ctx, val)| val.as_str().unwrap().to_string())
            .collect();

        assert_eq!(names, vec!["sidecar".to_string()]);
    }

    #[test]
    fn recursive_search_skips_keys_that_are_not_strings() {
        let yaml = parse(indoc! {r#"
            spec:
              12: a key that is not a string
              template:
                annotations:
                  alpha: 1
            "#});

        let annotations: Vec<_> = navigate_iter(&yaml, &query!["...", "annotations"])
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect();

        assert_eq!(annotations, vec![".spec.template.annotations"]);
    }

    const PEOPLE: &str = r#"
people:
- name: Felipe
  surname: Sere
  address:
    street: Foo
    city: Legoland
- name: Charlotte
  surname: Fereday
  address:
    street: Bar
    city: Duploton
"#;

    const DEPLOYMENT: &str = r#"
metadata:
  name: web
spec:
  template:
    metadata:
      labels:
        app: web
  containers:
  - name: web
  - name: sidecar
"#;

    fn paths(yaml: &Value, query: Query) -> Vec<String> {
        navigate_iter(yaml, &query)
            .map(|(ctx, _val)| ctx.path.as_jq())
            .collect()
    }

    #[test]
    fn a_named_query_spliced_into_another_query() {
        let yaml = parse(DEPLOYMENT);

        let labels = query!["metadata", "labels"];

        assert_eq!(
            paths(&yaml, query!["spec", "template", labels, "app"]),
            vec![".spec.template.metadata.labels.app"]
        );
    }

    #[test]
    fn a_spliced_query_at_the_start_and_at_the_end() {
        let yaml = parse(DEPLOYMENT);

        let head = query!["spec", "containers"];
        assert_eq!(
            paths(&yaml, query![head, "*", "name"]),
            vec![".spec.containers[0].name", ".spec.containers[1].name"]
        );

        let tail = query!["template", "metadata", "labels"];
        assert_eq!(
            paths(&yaml, query!["spec", tail]),
            vec![".spec.template.metadata.labels"]
        );
    }

    #[test]
    fn a_function_returning_a_query_is_a_valid_step() {
        fn containers() -> Query {
            query!["spec", "containers", "*"]
        }

        let yaml = parse(DEPLOYMENT);

        assert_eq!(
            paths(&yaml, query![containers(), "name"]),
            vec![".spec.containers[0].name", ".spec.containers[1].name"]
        );
    }

    #[test]
    fn splicing_is_flat() {
        let spliced = query!["a", query!["x", "y"], "b"];
        let inline = query!["a", "x", "y", "b"];

        assert_eq!(spliced.steps.len(), 4);
        // `Step` holds an `Arc<dyn Fn>`, so it has no `PartialEq` to compare with.
        assert_eq!(
            format!("{:?}", spliced.steps),
            format!("{:?}", inline.steps)
        );
    }

    #[test]
    fn splicing_a_recursive_query() {
        let yaml = parse(indoc! {r#"
            metadata:
              labels:
                alpha: 1
            spec:
              template:
                metadata:
                  labels:
                    charlie: 3
                foo:
                  bar:
                    labels:
                      echo: 5
            "#});

        let deep_labels = query!["...", "labels"];

        assert_eq!(
            paths(&yaml, query!["spec", deep_labels]),
            paths(&yaml, query!["spec", "...", "labels"])
        );
        assert_eq!(paths(&yaml, query!["spec", "...", "labels"]).len(), 2);
    }

    #[test]
    fn a_spliced_query_moves_the_cursor_unlike_has() {
        let yaml = parse(PEOPLE);

        let on_foo_street = || query!["address", r#where!("street" => |s: String| s == "Foo")];

        // Spliced in: the query walks into `.address` and carries on from there.
        assert_eq!(
            paths(&yaml, query!["people", "*", on_foo_street(), "city"]),
            vec![".people[0].address.city"]
        );

        // Wrapped in `has!`: it only asks, so we are still on the person.
        assert_eq!(
            paths(&yaml, query!["people", "*", has![on_foo_street()], "name"]),
            vec![".people[0].name"]
        );
    }

    #[test]
    fn a_spliced_predicate_query_still_only_asks() {
        let yaml = parse(PEOPLE);

        let is_felipe = query![r#where!("name" => |name: String| name == "Felipe")];

        assert_eq!(
            paths(&yaml, query!["people", "*", is_felipe, "name"]),
            vec![".people[0].name"]
        );
    }

    #[test]
    fn splicing_an_empty_query_adds_nothing() {
        let yaml = parse(DEPLOYMENT);

        assert_eq!(
            paths(&yaml, query!["metadata", Query::default(), "name"]),
            vec![".metadata.name"]
        );
    }

    #[test]
    fn steps_and_vecs_of_steps_are_query_elements() {
        let yaml = parse(DEPLOYMENT);

        assert_eq!(
            paths(
                &yaml,
                query![Step::field("metadata"), vec![Step::field("name")]]
            ),
            vec![".metadata.name"]
        );
    }

    #[test]
    fn queries_are_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}

        assert_send_sync::<Query>();
    }
}

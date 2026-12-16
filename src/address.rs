#![allow(dead_code)]
use std::collections::VecDeque;
use std::fmt::Write;

use serde_yaml::Value;

use crate::{get, value_name, Candidate, Query, SearchKind, Step};

#[derive(Clone, Default, Debug)]
pub(crate) struct Address(pub(crate) Vec<LocationFragment>);

impl std::fmt::Display for Address {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Address[")?;
        for location in &self.0 {
            f.write_char('.')?;
            location.fmt(f)?;
        }
        f.write_str("]")?;
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub(crate) enum LocationFragment {
    Field(String),
    Index(usize),
}

impl std::fmt::Display for LocationFragment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LocationFragment::Field(s) => f.write_str(s),
            LocationFragment::Index(i) => f.write_str(i.to_string().as_str()),
        }
    }
}

impl From<&String> for LocationFragment {
    fn from(value: &String) -> Self {
        Self::Field(value.clone())
    }
}

impl From<String> for LocationFragment {
    fn from(value: String) -> Self {
        Self::Field(value)
    }
}

impl From<usize> for LocationFragment {
    fn from(value: usize) -> Self {
        Self::Index(value)
    }
}

impl Address {
    pub(crate) fn extend(&self, fragment: impl Into<LocationFragment>) -> Address {
        let mut this = self.clone();
        this.0.push(fragment.into());
        this
    }

    pub(crate) fn append(&self, mut relative_address: Address) -> Address {
        let mut this = self.clone();
        this.0.append(&mut relative_address.0);
        this
    }
}

fn matches_any(root: &Value, query: &Query) -> bool {
    let mut candidates = VecDeque::from_iter([Candidate {
        starting_point: Address::default(),
        next_step: 0,
        search_kind: crate::SearchKind::default(),
    }]);
    while let Some(path_to_explore) = candidates.pop_front() {
        let found = find_more_addresses(path_to_explore, query, root);
        if found.hit.is_some() {
            return true;
        }
        candidates.extend(found.branching);
    }

    false
}

fn matching_addresses(root_node: &Value, query: &Query) -> Vec<Address> {
    let mut candidates = VecDeque::from_iter([Candidate {
        starting_point: Address::default(),
        next_step: 0,
        search_kind: crate::SearchKind::default(),
    }]);
    let mut addresses = Vec::new();

    while let Some(path_to_explore) = candidates.pop_front() {
        let found = find_more_addresses(path_to_explore, query, root_node);
        if let Some(address) = found.hit {
            addresses.push(address);
        }
        candidates.extend(found.branching);
    }

    addresses
}

/// The outcome of advancing the the query
#[derive(Debug)]
pub(crate) struct FindAddresses {
    /// there was a path that matched the query at this `Address`
    pub(crate) hit: Option<Address>,
    /// multiple viable candidates were found
    pub(crate) branching: Vec<Candidate>,
}

impl FindAddresses {
    fn hit(address: Address) -> FindAddresses {
        FindAddresses {
            hit: Some(address),
            branching: Vec::default(),
        }
    }

    fn nothing() -> FindAddresses {
        FindAddresses {
            hit: None,
            branching: Vec::default(),
        }
    }

    fn branching(candidates: Vec<Candidate>) -> FindAddresses {
        FindAddresses {
            hit: None,
            branching: candidates,
        }
    }
}

pub(crate) fn find_more_addresses(path: Candidate, query: &Query, root: &Value) -> FindAddresses {
    let current_address = path.starting_point;
    tracing::trace!("Looking at {current_address}");
    // Are we at the end of the query?
    let Some(next_step) = query.steps.get(path.next_step) else {
        return FindAddresses::hit(current_address);
    };
    let following_step = path.next_step + 1;
    tracing::trace!("The next step to take is '{next_step}'");

    // if not, can we get the node for the current address?
    let Some(node) = get(root, &current_address) else {
        return FindAddresses::nothing();
    };

    // if our `Candidate` is a recursive, we already know we need to add
    // all possible fields/indices as additional candidates
    // and keep searching with the normal query...
    let mut additional_paths = Vec::new();
    if let SearchKind::Recursive = &path.search_kind {
        tracing::trace!("Recursion, adding all fields...");
        if let Some(m) = node.as_mapping() {
            for (key, _) in m {
                // an `Address` can only point at string keys,
                // so anything else is not reachable by a query
                let Some(field) = key.as_str().map(|f| f.to_string()) else {
                    tracing::trace!("Skipping the key {key:?} in mapping for recursion from {current_address}, it is not a string");
                    continue;
                };
                tracing::trace!("Adding a candidate for \"{field}\" in mapping for recursion from {current_address}");
                additional_paths.push(Candidate {
                    starting_point: current_address.extend(field),
                    next_step: path.next_step,
                    search_kind: path.search_kind.clone(),
                })
            }
        }
        if let Some(s) = node.as_sequence() {
            for idx in 0..s.len() {
                tracing::trace!(
                    "Adding a candidate for \"{idx}\" in sequence for recursion from {current_address}"
                );
                additional_paths.push(Candidate {
                    starting_point: current_address.extend(idx),
                    next_step: path.next_step,
                    search_kind: path.search_kind.clone(),
                })
            }
        }
    }

    tracing::trace!("Checking pairing between {next_step} and {node:?}");
    let mut next = 'match_block: {
        match (next_step, node) {
            (Step::Field(f), Value::Mapping(m)) => {
                if m.get(f).is_none() {
                    FindAddresses::nothing()
                } else {
                    find_more_addresses(
                        Candidate {
                            starting_point: current_address.extend(f),
                            next_step: following_step,
                            search_kind: crate::SearchKind::default(),
                        },
                        query,
                        root,
                    )
                }
            }
            (Step::At(idx), Value::Sequence(s)) => {
                if s.get(*idx).is_none() {
                    FindAddresses::nothing()
                } else {
                    find_more_addresses(
                        Candidate {
                            starting_point: current_address.extend(*idx),
                            next_step: following_step,
                            search_kind: crate::SearchKind::default(),
                        },
                        query,
                        root,
                    )
                }
            }
            (Step::Range(r), Value::Sequence(_)) => {
                let mut additional_paths = Vec::new();
                for point in r.clone() {
                    additional_paths.push(Candidate {
                        starting_point: current_address.extend(point),
                        next_step: following_step,
                        search_kind: crate::SearchKind::default(),
                    });
                }
                FindAddresses::branching(additional_paths)
            }
            (Step::All, Value::Sequence(sequence)) => {
                let mut additional_paths = Vec::new();
                for point in 0..sequence.len() {
                    additional_paths.push(Candidate {
                        starting_point: current_address.extend(point),
                        next_step: following_step,
                        search_kind: crate::SearchKind::default(),
                    });
                }
                FindAddresses::branching(additional_paths)
            }
            (Step::Filter(None, predicate), value) => {
                if !predicate(value) {
                    FindAddresses::nothing()
                } else {
                    // a filter is only a predicate, it does not move us anywhere,
                    find_more_addresses(
                        Candidate {
                            starting_point: current_address.clone(),
                            next_step: following_step,
                            search_kind: crate::SearchKind::default(),
                        },
                        query,
                        root,
                    )
                }
            }
            (Step::Filter(Some(field), predicate), Value::Mapping(mapping)) => {
                let Some(value_to_check) = mapping.get(field) else {
                    break 'match_block FindAddresses::nothing();
                };

                if predicate(value_to_check) {
                    // a filter is only a predicate: it does not move
                    // us into the field it checked, same as `And`/`Or`
                    find_more_addresses(
                        Candidate {
                            starting_point: current_address.clone(),
                            next_step: following_step,
                            search_kind: crate::SearchKind::default(),
                        },
                        query,
                        root,
                    )
                } else {
                    FindAddresses::nothing()
                }
            }
            (Step::Has(sub_query), value) => {
                if matches_any(value, sub_query) {
                    find_more_addresses(
                        Candidate {
                            starting_point: current_address.clone(),
                            next_step: following_step,
                            search_kind: crate::SearchKind::default(),
                        },
                        query,
                        root,
                    )
                } else {
                    FindAddresses::nothing()
                }
            }
            (Step::Not(sub_query), value) => {
                if matches_any(value, sub_query) {
                    FindAddresses::nothing()
                } else {
                    find_more_addresses(
                        Candidate {
                            starting_point: current_address.clone(),
                            next_step: following_step,
                            search_kind: crate::SearchKind::default(),
                        },
                        query,
                        root,
                    )
                }
            }
            (Step::And(sub_queries), value) => {
                let all_match = sub_queries.iter().all(|q| matches_any(value, q));

                if all_match {
                    find_more_addresses(
                        Candidate {
                            starting_point: current_address.clone(),
                            next_step: following_step,
                            search_kind: crate::SearchKind::default(),
                        },
                        query,
                        root,
                    )
                } else {
                    FindAddresses::nothing()
                }
            }
            (Step::Or(sub_queries), value) => {
                let any_match = sub_queries.iter().any(|query| matches_any(value, query));

                if any_match {
                    find_more_addresses(
                        Candidate {
                            starting_point: current_address.clone(),
                            next_step: following_step,
                            search_kind: crate::SearchKind::default(),
                        },
                        query,
                        root,
                    )
                } else {
                    FindAddresses::nothing()
                }
            }
            (Step::Branch(sub_queries), value) => {
                let mut additional_paths = Vec::new();
                for sub_query in sub_queries {
                    for relative_address in matching_addresses(value, sub_query) {
                        additional_paths.push(Candidate {
                            starting_point: current_address.append(relative_address),
                            next_step: following_step,
                            search_kind: crate::SearchKind::default(),
                        })
                    }
                }

                FindAddresses::branching(additional_paths)
            }
            (Step::Recursive, _) => {
                // Fall into recursive mode...
                FindAddresses::branching(vec![Candidate {
                    starting_point: current_address,
                    next_step: following_step,
                    search_kind: crate::SearchKind::Recursive,
                }])
            }
            (step, value) => {
                let step = step.name();
                let value = value_name(value);
                tracing::trace!("'{step}' not supported for '{value}'",);

                FindAddresses::nothing()
            }
        }
    };

    next.branching.extend(additional_paths);
    tracing::trace!("This is the outcome of running the step: {next:?}");
    next
}

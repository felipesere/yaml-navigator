//! Scratch verification of every example that goes into the README.
#![cfg(feature = "serde")]
use serde_yaml::{Mapping, Value};
use yaml_navigator::{
    and, branch, has, navigate_iter, navigate_iter_mut, not, or, query, r#where, LendingIterator,
};

const DOC: &str = r#"
kind: Deployment
metadata:
  name: web
  labels:
    app: web
spec:
  replicas: 3
  template:
    metadata:
      labels:
        app: web
      annotations:
        checksum: abc123
    spec:
      containers:
        - name: web
          image: nginx:1.25
          ports:
            - 80
            - 443
        - name: sidecar
          image: envoy:1.29
"#;

fn doc() -> Value {
    serde_yaml::from_str(DOC).unwrap()
}

fn paths(query: yaml_navigator::Query) -> Vec<String> {
    navigate_iter(&doc(), &query)
        .map(|(ctx, _)| ctx.path.as_jq())
        .collect()
}

fn containers() -> yaml_navigator::Query {
    query!["spec", "template", "spec", "containers"]
}

fn found(query: yaml_navigator::Query) -> Vec<(String, Value)> {
    navigate_iter(&doc(), &query)
        .map(|(ctx, val)| (ctx.path.as_jq(), val.clone()))
        .collect()
}

#[test]
fn fields() {
    assert_eq!(
        found(query!["metadata", "name"]),
        vec![(".metadata.name".to_string(), Value::from("web"))]
    );
}

#[test]
fn index_and_range_and_all() {
    let containers = || query!["spec", "template", "spec", "containers"];

    assert_eq!(
        found(query!["spec", "template", "spec", "containers", 0, "name"]),
        vec![(
            ".spec.template.spec.containers[0].name".to_string(),
            Value::from("web")
        )]
    );

    assert_eq!(
        paths(query![
            "spec",
            "template",
            "spec",
            "containers",
            "*",
            "name"
        ]),
        vec![
            ".spec.template.spec.containers[0].name",
            ".spec.template.spec.containers[1].name"
        ]
    );

    assert_eq!(
        paths(query![
            "spec",
            "template",
            "spec",
            "containers",
            0,
            "ports",
            0..2
        ]),
        vec![
            ".spec.template.spec.containers[0].ports[0]",
            ".spec.template.spec.containers[0].ports[1]"
        ]
    );

    // just to keep the helper used
    assert_eq!(paths(containers()).len(), 1);
}

#[test]
fn recursive() {
    assert_eq!(
        paths(query!["...", "labels"]),
        vec![".metadata.labels", ".spec.template.metadata.labels"]
    );
}

#[test]
fn filter_on_a_sequence() {
    assert_eq!(
        found(query![
            "spec",
            "template",
            "spec",
            "containers",
            "*",
            r#where!("name" => |name: String| name == "sidecar"),
            "image"
        ]),
        vec![(
            ".spec.template.spec.containers[1].image".to_string(),
            Value::from("envoy:1.29")
        )]
    );
}

#[test]
fn filter_on_a_mapping() {
    assert_eq!(
        paths(query![
            "metadata",
            r#where!("name" => |name: String| name == "web"),
            "labels"
        ]),
        vec![".metadata.labels"]
    );
}

#[test]
fn filter_the_node_itself() {
    assert_eq!(
        found(query![
            "spec",
            "template",
            "spec",
            "containers",
            0,
            "ports",
            "*",
            r#where!(|port: u32| port == 443)
        ]),
        vec![(
            ".spec.template.spec.containers[0].ports[1]".to_string(),
            Value::from(443)
        )]
    );
}

#[test]
fn filter_a_whole_sequence_by_its_length() {
    assert_eq!(
        paths(query![
            "spec",
            "template",
            "spec",
            "containers",
            0,
            "ports",
            r#where!(|ports: Vec<Value>| ports.len() == 2)
        ]),
        vec![".spec.template.spec.containers[0].ports"]
    );
}

#[test]
fn filter_a_field_that_is_a_sequence() {
    assert_eq!(
        found(query![
            "spec",
            "template",
            "spec",
            "containers",
            "*",
            r#where!("ports" => |ports: Vec<Value>| ports.len() > 1),
            "name"
        ]),
        vec![(
            ".spec.template.spec.containers[0].name".to_string(),
            Value::from("web")
        )]
    );
}

#[test]
fn filter_a_whole_mapping() {
    assert_eq!(
        found(query![
            "spec",
            "template",
            "spec",
            "containers",
            "*",
            r#where!(|container: Mapping| container.len() == 3),
            "name"
        ]),
        vec![(
            ".spec.template.spec.containers[0].name".to_string(),
            Value::from("web")
        )]
    );
}

#[test]
fn has_a_subtree() {
    assert_eq!(
        found(query![
            "spec",
            "template",
            "spec",
            "containers",
            "*",
            has!["ports"],
            "name"
        ]),
        vec![(
            ".spec.template.spec.containers[0].name".to_string(),
            Value::from("web")
        )]
    );
}

#[test]
fn and_or() {
    assert_eq!(
        paths(query![
            "spec",
            "template",
            "spec",
            "containers",
            "*",
            and![query!["ports"], query!["image"]],
            "name"
        ]),
        vec![".spec.template.spec.containers[0].name"]
    );

    assert_eq!(
        paths(query![
            "spec",
            "template",
            "spec",
            "containers",
            "*",
            or![query!["ports"], query!["command"]],
            "name"
        ]),
        vec![".spec.template.spec.containers[0].name"]
    );
}

#[test]
fn branching() {
    assert_eq!(
        paths(query![
            "spec",
            "template",
            "metadata",
            branch!["labels", "annotations"]
        ]),
        vec![
            ".spec.template.metadata.labels",
            ".spec.template.metadata.annotations"
        ]
    );
}

#[test]
fn branch_over_indices() {
    assert_eq!(
        paths(query![
            "spec",
            "template",
            "spec",
            "containers",
            branch![query![0], query![1]],
            "name"
        ]),
        vec![
            ".spec.template.spec.containers[0].name",
            ".spec.template.spec.containers[1].name"
        ]
    );
}

#[test]
fn has_a_deep_subtree() {
    let on_nginx = query!["image", r#where!(|i: String| i.starts_with("nginx"))];

    assert_eq!(
        found(query![
            "spec",
            "template",
            "spec",
            "containers",
            "*",
            has![on_nginx],
            "name"
        ]),
        vec![(
            ".spec.template.spec.containers[0].name".to_string(),
            Value::from("web")
        )]
    );
}

#[test]
fn negative_lookup() {
    assert_eq!(
        paths(query!["...", "metadata", not!["annotations"], "labels"]),
        vec![".metadata.labels"]
    );
}

#[test]
fn negative_lookup_of_an_absent_field() {
    assert_eq!(
        found(query![
            "spec",
            "template",
            "spec",
            "containers",
            "*",
            not!["ports"],
            "name"
        ]),
        vec![(
            ".spec.template.spec.containers[1].name".to_string(),
            Value::from("sidecar")
        )]
    );
}

#[test]
fn negative_lookup_of_a_deep_subtree() {
    let on_nginx = query!["image", r#where!(|i: String| i.starts_with("nginx"))];

    assert_eq!(
        found(query![
            "spec",
            "template",
            "spec",
            "containers",
            "*",
            not![on_nginx],
            "name"
        ]),
        vec![(
            ".spec.template.spec.containers[1].name".to_string(),
            Value::from("sidecar")
        )]
    );
}

#[test]
fn mutating() {
    let mut yaml = doc();
    let images = query!["...", "containers", "*", "image"];

    {
        let mut iter = navigate_iter_mut(&mut yaml, &images);
        while let Some((_ctx, image)) = iter.next() {
            *image = Value::from("scratch");
        }
    }

    let after: Vec<_> = navigate_iter(&yaml, &images)
        .map(|(_ctx, val)| val.clone())
        .collect();
    assert_eq!(after, vec![Value::from("scratch"), Value::from("scratch")]);
}

#[test]
fn reusing_a_query_inside_another() {
    let containers = query!["spec", "template", "spec", "containers"];

    assert_eq!(
        paths(query![containers, "*", "name"]),
        vec![
            ".spec.template.spec.containers[0].name",
            ".spec.template.spec.containers[1].name"
        ]
    );

    assert_eq!(
        format!("{:?}", query!["a", query!["x", "y"], "b"].steps()),
        format!("{:?}", query!["a", "x", "y", "b"].steps())
    );
}

#[test]
fn a_helper_function_returning_a_query() {
    assert_eq!(
        paths(query![containers(), 0, "name"]),
        vec![".spec.template.spec.containers[0].name"]
    );
}

#[test]
fn splicing_versus_has() {
    let on_nginx = || query!["image", r#where!(|i: String| i.starts_with("nginx"))];

    assert_eq!(
        found(query![containers(), "*", on_nginx()]),
        vec![(
            ".spec.template.spec.containers[0].image".to_string(),
            Value::from("nginx:1.25")
        )]
    );

    assert_eq!(
        found(query![containers(), "*", has![on_nginx()], "name"]),
        vec![(
            ".spec.template.spec.containers[0].name".to_string(),
            Value::from("web")
        )]
    );
}
